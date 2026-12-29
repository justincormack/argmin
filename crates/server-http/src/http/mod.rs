// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! HTTP request/response adapters. Runtime failure authority and mapped evidence
//! are private capabilities, not caller-selected operation/stage tuples.
//!
//! External consumers cannot mint a stage:
//! ```compile_fail,E0603
//! use server_http::http::contracts::Stage;
//! let _ = Stage::Execution;
//! ```
//! Nor construct the authority or sealed mapped envelope:
//! ```compile_fail,E0603
//! use server_http::http::contracts::Authority;
//! let _ = Authority {};
//! ```
//! ```compile_fail,E0603
//! use server_http::http::contracts::MappedFailure;
//! let _ = MappedFailure {};
//! ```

mod admission;
/// HTTP frontend: parses requests, authenticates, dispatches to coordinator.
pub mod chunked;
pub mod conditional;
mod contracts;
mod encryption;
mod object_lock;
use contracts::{s3_response_to_hyper, ResponseOwner, ResponseTraceMeta};
pub use contracts::{
    BufferedPutRequest, DispatchedResponse, StreamingPutRequest, VerifiedBody as VerifiedPutBody,
};
pub mod multipart;
pub mod operation;
pub mod request;
pub mod response;
pub mod router;
pub mod serve;
mod sts;
pub mod xml;

use std::time::{Instant, SystemTime, UNIX_EPOCH};
use std::{
    pin::Pin,
    sync::{Arc, RwLock},
    task::{Context, Poll},
};

use auth::{authenticate_request, AuthContext, AuthMode, IdentityProvider};
use bytes::Bytes;
use hyper::body::{Body, Frame, Incoming, SizeHint};

use crate::coordinator::BeginStreamPartRequest;
use crate::coordinator::BucketRequest;
use crate::coordinator::ChecksumClaim;
use crate::coordinator::Coordinator;
use crate::coordinator::CopyObjectRequest;
use crate::coordinator::CopySource;
use crate::coordinator::EncodedChecksumClaim;
use crate::coordinator::FinalizeStreamPartRequest;
use crate::coordinator::MetadataDirective;
use crate::coordinator::MultipartObjectRequest;
use crate::coordinator::ObjectRequest;
use crate::coordinator::ObjectVersionRequest;
use crate::coordinator::PutObjectPolicyContext;
use crate::coordinator::TaggingDirective;
use crate::coordinator::UploadPartCopyRequest;
use crate::coordinator::{AuthorizePutObjectRequest, AuthorizedPutObjectWrite};
use crate::error::{ManagedEncryptionReadHeader, ServerError};
use crate::metadata_blob::{MetadataBlob, USER_METADATA_SIZE_LIMIT};
use checksum::{ChecksumAlgorithm, ChecksumType, MultipartChecksumConfig, RawChecksum};
use conditional::{
    copy_source_condition_from_headers, delete_condition_from_headers, read_condition_from_headers,
    write_condition_from_headers,
};
use request::{S3Request, ServiceRequest, TransportSecurity};
use response::{ErrorDiagnostic, S3Response, WireResponseIds};
use router::{
    route_buffered, BufferedRoute, BufferedRouteError, EndpointKind, LegacyOperation, LegacyRoute,
    S3ControlOperation, S3ControlRouteError, ServiceKind, ServiceOperation,
};
use s3_types::{
    parse_account_regional_bucket_name, requires_sigv4, BucketLifecycleConfiguration,
    BucketNamespace, LegalHoldStatus, ObjectLockMode, ObjectLockState, ObjectRetention,
    StoredLegalHoldStatus, VersionId, WebsiteRedirectLocation, WebsiteRedirectLocationError,
    WEBSITE_REDIRECT_LOCATION_HEADER_NAME,
};
use server_core::sse::{
    SseCustomerRequest, SseCustomerWriteContext, SSE_CUSTOMER_ALGORITHM, SSE_C_CUSTOMER_KEY_LEN,
};
use server_core::system_metadata::{
    is_checksum_algorithm_header_name, is_checksum_value_header_name,
    is_system_metadata_header_name, SystemMetadata,
};
use storage::{BucketName, ManagedEncryptionAlgorithm, ObjectKey, SessionId, UploadId};
use tokio::sync::{mpsc, OwnedSemaphorePermit};

const TRACE_TARGET: &str = "server_http";
const S3_MAX_LIST_KEYS: u32 = 1_000;
const SLOW_REQUEST_EVENT_THRESHOLD_US: u128 = 5_000_000;
const SYSTEM_METADATA_SIZE_LIMIT: usize = 2 * 1024;
const INVALID_REDIRECT_LOCATION_MESSAGE: &str =
    "The website redirect location must have a prefix of 'http://' or 'https://' or '/'.";
const REQUEST_ID_ALPHABET: &[u8; 36] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
const AWS_SERVER_HEADER_VALUE: &str = "AmazonS3";

#[cfg(test)]
thread_local! {
    static SUPPRESS_EXPECTED_PANIC_ON_500_DIAGNOSTICS: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(any(test, debug_assertions))]
fn should_dump_panic_on_500_flight_recorder() -> bool {
    #[cfg(test)]
    {
        if SUPPRESS_EXPECTED_PANIC_ON_500_DIAGNOSTICS.with(std::cell::Cell::get) {
            return false;
        }
    }
    true
}

#[derive(Clone, Copy)]
pub(crate) struct ResponseFailureDiagnostics {
    #[cfg(any(test, debug_assertions))]
    panic_on_500: bool,
    #[cfg(any(test, debug_assertions))]
    abort_on_500: bool,
}

impl ResponseFailureDiagnostics {
    #[cfg(any(test, debug_assertions))]
    pub(crate) const fn new(panic_on_500: bool, abort_on_500: bool) -> Self {
        Self {
            panic_on_500,
            abort_on_500,
        }
    }

    #[cfg(not(any(test, debug_assertions)))]
    pub(crate) const fn disabled() -> Self {
        Self {}
    }
}

pub(crate) fn new_request_trace_context() -> observability::TraceContext {
    let mut trace_bytes = [0u8; 16];
    argmin_crypto::random::fill(&mut trace_bytes).expect("system randomness is available");

    let mut request_id = String::with_capacity(16);
    let mut random_bytes = [0u8; 32];
    while request_id.len() < 16 {
        argmin_crypto::random::fill(&mut random_bytes).expect("system randomness is available");
        for byte in random_bytes {
            if byte < 252 {
                request_id.push(REQUEST_ID_ALPHABET[(byte % 36) as usize] as char);
                if request_id.len() == 16 {
                    break;
                }
            }
        }
    }

    let mut trace_id = String::with_capacity(32);
    for byte in trace_bytes {
        use std::fmt::Write;
        let _ = write!(trace_id, "{byte:02x}");
    }

    observability::TraceContext::from_ids(observability::TraceContextIds {
        trace_id,
        request_id,
    })
}

#[must_use]
pub fn new_host_id() -> String {
    use base64::Engine as _;

    let mut bytes = [0u8; 32];
    argmin_crypto::random::fill(&mut bytes).expect("system randomness is available");
    base64::engine::general_purpose::STANDARD_NO_PAD.encode(bytes)
}

fn current_trace_context() -> observability::TraceContext {
    observability::current_context().unwrap_or_else(new_request_trace_context)
}

fn parse_optional_u32<S: AsRef<str>>(
    raw: Option<S>,
    invalid_reason: &str,
) -> Result<Option<u32>, ServerError> {
    raw.map(|value| {
        value
            .as_ref()
            .parse::<u32>()
            .map_err(|_| ServerError::InvalidArgument {
                reason: invalid_reason.to_string(),
            })
    })
    .transpose()
}

fn parse_u32_or_default<S: AsRef<str>>(
    raw: Option<S>,
    default: u32,
    invalid_reason: &str,
) -> Result<u32, ServerError> {
    Ok(parse_optional_u32(raw, invalid_reason)?.unwrap_or(default))
}

fn parse_optional_upload_id_marker(raw: Option<&str>) -> Result<Option<UploadId>, ServerError> {
    raw.filter(|value| !value.is_empty())
        .map(|value| {
            UploadId::try_from(value).map_err(|_| ServerError::InvalidArgumentValue {
                reason: "Invalid uploadId marker".to_string(),
                argument_name: "upload-id-marker".to_string(),
                argument_value: value.to_string(),
            })
        })
        .transpose()
}

fn parse_optional_s3_list_integer(
    raw: Option<impl AsRef<str>>,
    argument_name: &str,
) -> Result<Option<u32>, ServerError> {
    let Some(value) = raw.map(|value| value.as_ref().to_string()) else {
        return Ok(None);
    };
    if value.is_empty() {
        return Ok(None);
    }

    match value.parse::<i32>() {
        Ok(parsed) if parsed >= 0 => Ok(Some(parsed as u32)),
        Ok(_) => Err(ServerError::InvalidArgumentValue {
            reason: format!("Argument {argument_name} must be an integer between 0 and 2147483647"),
            argument_name: argument_name.to_string(),
            argument_value: value,
        }),
        Err(_) => Err(ServerError::InvalidArgumentValue {
            reason: format!("Provided {argument_name} not an integer or within integer range"),
            argument_name: argument_name.to_string(),
            argument_value: value,
        }),
    }
}

fn validate_list_encoding_type(raw: Option<&str>) -> Result<(), ServerError> {
    match raw {
        None | Some("url") => Ok(()),
        Some(value) => Err(ServerError::InvalidArgumentValue {
            reason: "Invalid Encoding Method specified in Request".to_string(),
            argument_name: "encoding-type".to_string(),
            argument_value: value.to_string(),
        }),
    }
}

fn canned_acl_and_header_grants_conflict() -> ServerError {
    ServerError::InvalidRequest {
        reason: "Specifying both Canned ACLs and Header Grants is not allowed".to_string(),
    }
}

fn acl_xml_and_header_grants_conflict() -> ServerError {
    ServerError::UnexpectedContent
}

fn parse_bucket_name(name: &str) -> Result<BucketName, ServerError> {
    BucketName::try_from(name.to_string()).map_err(|error| ServerError::InvalidBucketName {
        reason: error.to_string(),
    })
}

fn validate_untag_resource_tag_key_members(tag_keys: &[String]) -> Result<(), ServerError> {
    if tag_keys.is_empty() {
        return Err(xml::empty_s3_control_tag_set());
    }
    if tag_keys.len() > s3_types::MAX_BUCKET_TAGS || tag_keys.iter().any(String::is_empty) {
        return Err(xml::invalid_s3_control_tag());
    }
    let mut unique = std::collections::HashSet::new();
    if tag_keys.iter().any(|key| !unique.insert(key.as_str())) {
        return Err(ServerError::InvalidTag {
            reason: "Duplicate tag keys are not supported.".to_string(),
            tag_key: None,
            tag_value: None,
        });
    }
    Ok(())
}

fn validate_untag_resource_tag_key_values(
    tag_keys: Vec<String>,
) -> Result<Vec<s3_types::TagKey>, ServerError> {
    tag_keys
        .into_iter()
        .map(|key| {
            if key.starts_with("aws:") {
                return Err(xml::reserved_s3_control_tag());
            }
            s3_types::TagKey::new(key).map_err(|_| xml::invalid_s3_control_tag())
        })
        .collect::<Result<Vec<_>, _>>()
}

fn parse_object_key(key: &str) -> Result<ObjectKey, ServerError> {
    ObjectKey::try_from(key.to_string()).map_err(|error| ServerError::InvalidRequest {
        reason: error.to_string(),
    })
}

fn parse_copy_source_header(
    copy_source: &str,
) -> Result<(BucketName, ObjectKey, Option<VersionId>), ServerError> {
    let (src_bucket_raw, src_key, src_version_id_str) = request::parse_copy_source(copy_source)?;
    let src_bucket =
        BucketName::try_from(src_bucket_raw.clone()).map_err(|_| ServerError::BucketNotFound {
            name: src_bucket_raw,
        })?;
    let src_version_id = request::parse_optional_version_id(src_version_id_str)?;
    Ok((src_bucket, src_key, src_version_id))
}

fn bucket_request<'a>(
    bucket: &BucketName,
    requester: crate::coordinator::Requester,
    expected_bucket_owner: Option<&'a str>,
) -> Result<BucketRequest<'a>, ServerError> {
    Ok(BucketRequest::new(
        bucket.clone(),
        requester,
        expected_bucket_owner,
    ))
}

fn object_request<'a>(
    bucket: &BucketName,
    key: &str,
    requester: crate::coordinator::Requester,
    expected_bucket_owner: Option<&'a str>,
) -> Result<ObjectRequest<'a>, ServerError> {
    Ok(ObjectRequest::new(
        bucket.clone(),
        parse_object_key(key)?,
        requester,
        expected_bucket_owner,
    ))
}

fn object_version_request<'a>(
    bucket: &BucketName,
    key: &str,
    version_id: Option<VersionId>,
    requester: crate::coordinator::Requester,
    expected_bucket_owner: Option<&'a str>,
) -> Result<ObjectVersionRequest<'a>, ServerError> {
    Ok(ObjectVersionRequest::new(
        bucket.clone(),
        parse_object_key(key)?,
        version_id,
        requester,
        expected_bucket_owner,
    ))
}

fn multipart_object_request<'a>(
    bucket: &BucketName,
    key: &str,
    upload_id: UploadId,
    requester: crate::coordinator::Requester,
    expected_bucket_owner: Option<&'a str>,
) -> Result<MultipartObjectRequest<'a>, ServerError> {
    Ok(MultipartObjectRequest::new(
        bucket.clone(),
        parse_object_key(key)?,
        upload_id,
        requester,
        expected_bucket_owner,
    ))
}

fn invalid_upload_id_error(upload_id: &str) -> ServerError {
    ServerError::NoSuchUpload {
        upload_id: upload_id.to_string(),
    }
}

fn parse_present_upload_id(upload_id: &str) -> Result<UploadId, ServerError> {
    UploadId::try_from(upload_id).map_err(|_| invalid_upload_id_error(upload_id))
}

fn parse_required_upload_id(raw: Option<&str>) -> Result<UploadId, ServerError> {
    let upload_id = raw.ok_or_else(|| ServerError::InvalidRequest {
        reason: "missing uploadId query parameter".to_string(),
    })?;
    parse_present_upload_id(upload_id)
}

fn current_auth_epoch_secs() -> Result<u64, ServerError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ServerError::Auth(auth::AuthError::RequestExpired))
        .map(|duration| duration.as_secs())
}

#[doc(hidden)]
pub fn fuzz_upload_id_query_entrypoints(
    multipart_query: &str,
    list_multipart_query: &str,
    upload_part_query: &str,
) {
    let multipart_upload_id = request::query_param_lossy(multipart_query, "uploadId");
    let _ = parse_required_upload_id(multipart_upload_id.as_deref());
    let upload_id_marker = request::query_param_lossy(list_multipart_query, "upload-id-marker");
    let _ = parse_optional_upload_id_marker(upload_id_marker.as_deref());
    if let Ok((upload_id_raw, _)) = request::parse_upload_part_query(upload_part_query) {
        let _ = parse_present_upload_id(upload_id_raw.as_str());
    }
}

const MAX_WRITE_REQUEST_HEADER_SECTION_SIZE: usize = 8 * 1024;

/// Measure the complete section before resolving the independent metadata
/// limits. S3 reports the full size, including fields after the first overflow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WriteSizeError {
    Section,
    User(usize),
    System(usize),
}

impl WriteSizeError {
    fn diagnostic(self) -> ServerError {
        match self {
            Self::Section => ServerError::RequestHeaderSectionTooLarge,
            Self::User(size) => ServerError::MetadataTooLargeDetailed {
                size,
                max_size_allowed: USER_METADATA_SIZE_LIMIT,
            },
            Self::System(size) => ServerError::MetadataTooLargeDetailed {
                size,
                max_size_allowed: SYSTEM_METADATA_SIZE_LIMIT,
            },
        }
    }
}

fn validate_write_request_header_section_size(req: &S3Request) -> Result<(), WriteSizeError> {
    // Live S3 PUTs charge the request target and four framing bytes per
    // field. After those, identical requests sometimes disagree with
    // 200..=205 bytes left. Reserve the smallest consistently accepted
    // margin. See guides/aws-compatibility.md for the measurements.
    const S3_REQUEST_OVERHEAD: usize = 206;
    let target_len = req
        .uri
        .path_and_query()
        .map_or(1, |target| target.as_str().len());
    let mut total = S3_REQUEST_OVERHEAD.saturating_add(target_len);
    for (name, value) in req.raw_headers() {
        total = total
            .saturating_add(name.as_str().len())
            .saturating_add(b": ".len())
            .saturating_add(value.as_bytes().len())
            .saturating_add(b"\r\n".len());
    }
    if total > MAX_WRITE_REQUEST_HEADER_SECTION_SIZE {
        return Err(WriteSizeError::Section);
    }
    Ok(())
}

fn validate_metadata_size<'a>(
    headers: impl IntoIterator<Item = (&'a str, &'a [u8])>,
    system_header: fn(&str) -> bool,
) -> Result<(), WriteSizeError> {
    let (mut user, mut system) = (0usize, 0usize);
    for (name, value) in headers {
        let lower = name.to_ascii_lowercase();
        if let Some(key) = lower.strip_prefix("x-amz-meta-") {
            user = user
                .saturating_add(key.len())
                .saturating_add(crate::metadata_blob::user_metadata_value_size_bytes(value));
        } else if system_header(&lower) {
            system = system
                .saturating_add(name.len())
                .saturating_add(value.len());
        }
    }
    if user > USER_METADATA_SIZE_LIMIT {
        return Err(WriteSizeError::User(user));
    }
    if system > SYSTEM_METADATA_SIZE_LIMIT {
        return Err(WriteSizeError::System(system));
    }
    Ok(())
}

fn parse_website_redirect_location(value: &str) -> Result<WebsiteRedirectLocation, ServerError> {
    WebsiteRedirectLocation::new(value).map_err(|err| match err {
        WebsiteRedirectLocationError::Empty
        | WebsiteRedirectLocationError::InvalidHeaderBytes
        | WebsiteRedirectLocationError::InvalidPrefix => ServerError::InvalidRedirectLocation {
            reason: INVALID_REDIRECT_LOCATION_MESSAGE.to_string(),
        },
    })
}

fn parse_request_metadata<'a, I>(headers: I) -> Result<(MetadataBlob, SystemMetadata), ServerError>
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    let headers: Vec<(&str, &str)> = headers.into_iter().collect();
    validate_metadata_size(
        headers
            .iter()
            .map(|(name, value)| (*name, value.as_bytes())),
        is_system_metadata_header_name,
    )
    .map_err(WriteSizeError::diagnostic)?;
    for (name, value) in &headers {
        if name.eq_ignore_ascii_case(WEBSITE_REDIRECT_LOCATION_HEADER_NAME) {
            parse_website_redirect_location(value)?;
        }
    }
    Ok((
        MetadataBlob::from_headers(&headers)?,
        SystemMetadata::from_header_iter(headers)?,
    ))
}

fn parse_request_metadata_without_checksum_headers<'a, I>(
    headers: I,
) -> Result<(MetadataBlob, SystemMetadata), ServerError>
where
    I: IntoIterator<Item = (&'a str, &'a [u8])>,
{
    let headers = headers
        .into_iter()
        .filter(|(name, _)| {
            !is_checksum_algorithm_header_name(name)
                && !name.eq_ignore_ascii_case("x-amz-checksum-type")
                && !is_checksum_value_header_name(name)
        })
        .collect::<Vec<_>>();
    validate_metadata_size(headers.iter().copied(), is_system_metadata_header_name)
        .map_err(WriteSizeError::diagnostic)?;
    for (name, value) in &headers {
        if name.eq_ignore_ascii_case(WEBSITE_REDIRECT_LOCATION_HEADER_NAME) {
            parse_website_redirect_location(&request::latin1_header_text(value))?;
        }
    }
    let metadata =
        MetadataBlob::from_wire_header_iter(headers.iter().copied()).map_err(|error| {
            ServerError::InvalidRequest {
                reason: error.to_string(),
            }
        })?;
    let system = SystemMetadata::from_wire_content_headers(headers).map_err(|error| {
        ServerError::InvalidRequest {
            reason: error.to_string(),
        }
    })?;
    Ok((metadata, system))
}

fn parse_version_id(req: &S3Request) -> Result<Option<VersionId>, request::InvalidVersionId> {
    request::parse_optional_version_id(req.query_param_lossy("versionId"))
}

fn ensure_lifecycle_rule_ids(
    mut config: BucketLifecycleConfiguration,
) -> Result<BucketLifecycleConfiguration, ServerError> {
    for rule in &mut config.rules {
        if rule.id.is_none() {
            rule.id = Some(generate_lifecycle_rule_id()?);
        }
    }
    Ok(config)
}

fn generate_lifecycle_rule_id() -> Result<String, ServerError> {
    use base64::Engine;

    let mut bytes = [0u8; 16];
    argmin_crypto::random::fill(&mut bytes).map_err(|_| ServerError::InternalError {
        reason: "failed to generate lifecycle rule ID".to_string(),
    })?;

    // Format as UUIDv4, then base64-encode the textual UUID without padding.
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let uuid = format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15]
    );
    Ok(base64::engine::general_purpose::STANDARD_NO_PAD.encode(uuid))
}

fn expected_bucket_owner(req: &S3Request) -> Option<&str> {
    req.header("x-amz-expected-bucket-owner")
}

fn expected_source_bucket_owner(req: &S3Request) -> Option<&str> {
    req.header("x-amz-source-expected-bucket-owner")
}

fn parse_bucket_namespace(
    req: &S3Request,
    bucket: &BucketName,
) -> Result<BucketNamespace, ServerError> {
    if req.header_count("x-amz-bucket-namespace") > 1 {
        return Err(ServerError::InvalidArgument {
            reason: "x-amz-bucket-namespace must not be repeated".to_string(),
        });
    }
    let account_regional_name = s3_types::parse_account_regional_bucket_name(bucket.as_str());
    let Some(value) = req.header("x-amz-bucket-namespace") else {
        if account_regional_name.is_some() {
            return Err(ServerError::MissingNamespaceHeader);
        }
        return Ok(BucketNamespace::Global);
    };
    let namespace = value
        .parse::<BucketNamespace>()
        .map_err(|_| ServerError::InvalidArgument {
            reason: format!("invalid x-amz-bucket-namespace: {value}"),
        })?;
    if namespace == BucketNamespace::Global && account_regional_name.is_some() {
        return Err(
            ServerError::GlobalNamespaceHeaderRejectedForAccountRegionalBucket {
                bucket: bucket.to_string(),
            },
        );
    }
    Ok(namespace)
}

fn complete_multipart_write_condition_from_headers(
    req: &S3Request,
) -> Result<crate::conditional::WriteCondition, ServerError> {
    if req
        .header("if-match")
        .is_some_and(|value| value.trim().is_empty())
    {
        return Err(ServerError::CompleteMultipartEmptyIfMatch);
    }
    if req
        .header("if-none-match")
        .is_some_and(|value| value.trim() != "*")
    {
        return Err(ServerError::CompleteMultipartIfNoneMatchNotImplemented);
    }
    write_condition_from_headers(req)
}

fn reject_copy_directory_features(req: &S3Request) -> Result<(), ServerError> {
    const DIRECTORY_BUCKET_ONLY_OBJECT_HEADERS: [&str; 6] = [
        "x-amz-write-offset-bytes",
        "x-amz-rename-source",
        "x-amz-rename-source-if-match",
        "x-amz-rename-source-if-none-match",
        "x-amz-rename-source-if-modified-since",
        "x-amz-rename-source-if-unmodified-since",
    ];

    if let Some(header) = DIRECTORY_BUCKET_ONLY_OBJECT_HEADERS
        .into_iter()
        .find(|header| req.header(header).is_some())
    {
        return Err(ServerError::HeaderNotImplemented {
            header: header.to_string(),
        });
    }

    if req.query_param_lossy("renameObject").is_some() {
        return Err(ServerError::QueryParameterNotImplemented {
            query_parameter: "renameObject".to_string(),
        });
    }

    Ok(())
}

/// The HTTP frontend that handles incoming requests.
pub struct HttpFrontend {
    pub coordinator: Arc<Coordinator>,
    pub identity_provider: IdentityProvider,
    pub host_id: Arc<str>,
    #[cfg(test)]
    test_storage_cluster: Arc<storage::StorageCluster>,
    #[cfg(test)]
    actual_cors_metadata_lookup_count: std::sync::atomic::AtomicUsize,
}

enum RegionHintScope<'a> {
    Bucket(Option<&'a str>),
    Object(&'a str),
    None,
}

impl Clone for HttpFrontend {
    fn clone(&self) -> Self {
        Self {
            coordinator: Arc::clone(&self.coordinator),
            identity_provider: self.identity_provider.clone(),
            host_id: Arc::clone(&self.host_id),
            #[cfg(test)]
            test_storage_cluster: Arc::clone(&self.test_storage_cluster),
            #[cfg(test)]
            actual_cors_metadata_lookup_count: std::sync::atomic::AtomicUsize::new(
                self.actual_cors_metadata_lookup_count
                    .load(std::sync::atomic::Ordering::Relaxed),
            ),
        }
    }
}

enum S3HyperBodyState {
    Buffered(Option<Bytes>),
    Streaming(StreamingHyperBodyState),
}

struct OutgoingWorkerPanic {
    // Any panic payload may be Send but not Sync. Keep the original opaque
    // payload owned, without exposing it in client XML or diagnostic text.
    _payload: std::sync::Mutex<Box<dyn std::any::Any + Send>>,
}
impl std::fmt::Debug for OutgoingWorkerPanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OutgoingWorkerPanic(..)")
    }
}

enum ReadWorkerFailure {
    Read(ServerError),
    Panic(OutgoingWorkerPanic),
    Terminated,
}

struct StreamingHyperBodyState {
    // A terminal Ok(None) is explicit: sender disappearance is not EOF.
    rx: mpsc::Receiver<Result<Option<(Bytes, bool)>, ReadWorkerFailure>>,
    resume_worker_after_first_frame: Option<std::sync::mpsc::Sender<()>>,
    first_frame_returned: bool,
    terminal: bool,
}

struct ResponseBodyTrace {
    owner: ResponseOwner,
    status_code: u16,
    body_len: u64,
    bytes_sent: u64,
    streaming: bool,
    terminal_event_emitted: bool,
}

impl ResponseBodyTrace {
    fn new(owner: ResponseOwner, status_code: u16, body_len: u64, streaming: bool) -> Self {
        Self {
            owner,
            status_code,
            body_len,
            bytes_sent: 0,
            streaming,
            terminal_event_emitted: false,
        }
    }

    fn worker_context(&self) -> observability::TraceContext {
        self.owner.meta().context.clone()
    }

    fn elapsed_lifetime_us(&self) -> u128 {
        self.owner.meta().started_at.elapsed().as_micros()
    }

    fn request_summary(&self) -> observability::RequestSummary<'_> {
        observability::RequestSummary {
            method: &self.owner.meta().method,
            path: &self.owner.meta().path,
            query: self.owner.meta().query,
            status_code: self.status_code,
            streaming: self.streaming,
            body_len: self.body_len,
            bytes_sent: self.bytes_sent,
            lifetime_us: self.elapsed_lifetime_us(),
        }
    }

    fn emit_slow_request_if_needed(&self, outcome: &'static str, error_code: Option<&str>) {
        let summary = self.request_summary();
        if summary.lifetime_us < SLOW_REQUEST_EVENT_THRESHOLD_US {
            return;
        }
        let _ = observability::emit_slow_request(
            &self.owner.meta().context,
            TRACE_TARGET,
            summary,
            outcome,
            error_code,
        );
    }

    fn record_bytes(&mut self, len: usize) {
        self.bytes_sent += len as u64;
    }

    fn emit_finish(&mut self, outcome: &'static str) {
        if self.terminal_event_emitted {
            return;
        }
        self.terminal_event_emitted = true;
        #[cfg(test)]
        contracts::testing::completed(
            self.owner.meta().wire_ids.host_id(),
            contracts::testing::CompletionObservation::Body {
                status: self.status_code,
                outcome,
            },
        );
        self.emit_slow_request_if_needed(outcome, None);
        let _ = observability::emit_request_finish(
            &self.owner.meta().context,
            TRACE_TARGET,
            self.request_summary(),
            outcome,
        );
    }

    fn emit_error(&mut self, err: &ServerError) {
        let diagnostic = ErrorDiagnostic {
            status_code: err.http_status(),
            error_code: err.s3_error_code(),
            cause_label: err.diagnostic_cause_label(),
            cause_chain: err.diagnostic_cause_chain(),
        };
        self.emit_error_diagnostic(&diagnostic);
    }

    fn emit_error_diagnostic(&mut self, diagnostic: &ErrorDiagnostic) {
        if self.terminal_event_emitted {
            return;
        }
        self.terminal_event_emitted = true;
        self.emit_slow_request_if_needed("error", Some(diagnostic.error_code));
        let summary = self.request_summary();
        let _ = observability::emit_request_error(
            &self.owner.meta().context,
            TRACE_TARGET,
            summary,
            "response_body",
            diagnostic.error_code,
            diagnostic.cause_label,
        );
        if summary.status_code == 500 {
            let _ = observability::emit_http_500_cause_chain(
                &self.owner.meta().context,
                TRACE_TARGET,
                summary,
                diagnostic.cause_label,
                &diagnostic.cause_chain,
            );
        }
    }
}

pub struct S3HyperBody {
    state: S3HyperBodyState,
    commit_signal: Option<Arc<contracts::transport::CommitSignal>>,
    trace: Option<ResponseBodyTrace>,
    lifetime: Arc<ResponseLifetime>,
}

// One indivisible resource: clones neither recount the request nor separate
// accounting from capacity. Drop accounting before waking a new permit owner.
#[derive(Clone)]
pub(crate) struct HttpRequestAdmission {
    _inner: Arc<HttpRequestAdmissionInner>,
}

struct HttpRequestAdmissionInner {
    _service: Option<admission::Service>,
    _inflight_requests_guard: observability::InflightRequestsGuard,
    _permit: OwnedSemaphorePermit,
}

impl std::fmt::Debug for HttpRequestAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpRequestAdmission")
            .finish_non_exhaustive()
    }
}

impl HttpRequestAdmission {
    #[cfg(test)]
    pub(crate) fn new(permit: OwnedSemaphorePermit) -> Self {
        Self::with_service(permit, None)
    }

    fn with_service(permit: OwnedSemaphorePermit, service: Option<admission::Service>) -> Self {
        Self {
            _inner: Arc::new(HttpRequestAdmissionInner {
                _service: service,
                _inflight_requests_guard: observability::inflight_requests_guard(),
                _permit: permit,
            }),
        }
    }
}

// Shared by body, synchronous reader, and actual transport. Returning the last
// frame to Hyper is not delivery: retain diagnostics, unread Incoming, and
// admission until the transport flushes the final framing or is cancelled.
struct ResponseLifetime {
    // Only a committed stream can acquire a new failure after conversion.
    abort: std::sync::OnceLock<Arc<contracts::MappedFailure>>,
    unread_request_body: std::sync::Mutex<Option<Incoming>>,
    owner: ResponseOwner,
    status_code: u16,
    source_complete: std::sync::atomic::AtomicBool,
    head_suppressed: std::sync::atomic::AtomicBool,
    _admission: Option<HttpRequestAdmission>,
}

impl ResponseLifetime {
    fn new(
        admission: Option<HttpRequestAdmission>,
        trace: &ResponseBodyTrace,
        complete: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            abort: std::sync::OnceLock::new(),
            unread_request_body: std::sync::Mutex::new(None),
            owner: trace.owner.clone(),
            status_code: trace.status_code,
            source_complete: std::sync::atomic::AtomicBool::new(complete),
            head_suppressed: std::sync::atomic::AtomicBool::new(false),
            _admission: admission,
        })
    }

    fn suppress_for_head(&self) {
        self.head_suppressed
            .store(true, std::sync::atomic::Ordering::Release);
    }

    fn is_head_suppressed(&self) -> bool {
        self.head_suppressed
            .load(std::sync::atomic::Ordering::Acquire)
    }

    fn source_completed(&self) {
        self.source_complete
            .store(true, std::sync::atomic::Ordering::Release);
    }

    fn is_source_complete(&self) -> bool {
        self.source_complete
            .load(std::sync::atomic::Ordering::Acquire)
    }

    fn transport_finished(&self, committed: bool, completed: bool) {
        let _trace = observability::AttachedTrace::new(self.owner.meta().context.clone());
        contracts::observe_transport(
            self.owner.contract(),
            self.status_code,
            committed,
            completed,
            self.is_source_complete(),
            self.is_head_suppressed(),
        );
        #[cfg(test)]
        contracts::testing::completed(
            self.owner.meta().wire_ids.host_id(),
            contracts::testing::CompletionObservation::Transport {
                status: self.status_code,
                committed,
                completed,
                source_complete: self.is_source_complete(),
                suppressed_head: self.is_head_suppressed(),
            },
        );
        if let Some(mapped) = self.abort.get().or_else(|| self.owner.mapped_failure()) {
            mapped.observe(if completed {
                "transport_flushed"
            } else {
                "transport_cancelled"
            });
        }
    }
}

impl S3HyperBody {
    fn buffered(
        body: Vec<u8>,
        admission: Option<HttpRequestAdmission>,
        trace: ResponseBodyTrace,
    ) -> Self {
        let lifetime = ResponseLifetime::new(admission, &trace, body.is_empty());
        Self {
            state: S3HyperBodyState::Buffered(Some(Bytes::from(body))),
            commit_signal: None,
            trace: Some(trace),
            lifetime,
        }
    }

    fn streaming(
        body: crate::coordinator::ReadHandle,
        admission: Option<HttpRequestAdmission>,
        read_chunk_size: usize,
        trace: ResponseBodyTrace,
        first_read: Option<contracts::FirstRead>,
    ) -> Self {
        let worker_trace = trace.worker_context();
        #[cfg(test)]
        let worker_ids = trace.owner.meta().wire_ids.clone();
        let empty_complete = first_read
            .as_ref()
            .is_some_and(contracts::FirstRead::empty_complete);
        let lifetime = ResponseLifetime::new(admission, &trace, empty_complete);
        let worker_lifetime = Arc::clone(&lifetime);
        let (tx, rx) = mpsc::channel(2);
        let (resume_worker_tx, resume_worker_rx) = std::sync::mpsc::channel();
        let (commit_signal, resume_worker_after_first_frame) =
            match (trace.owner.contract(), first_read.is_some()) {
                (Some(contract), true) => (
                    Some(contracts::transport::CommitSignal::new(
                        Arc::clone(contract),
                        resume_worker_tx,
                    )),
                    None,
                ),
                _ => (None, Some(resume_worker_tx)),
            };
        tokio::task::spawn_blocking(move || {
            // The same lifetime survives cancellation during synchronous I/O.
            let _lifetime = worker_lifetime;
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let mut first_read = first_read;
                let _trace = observability::AttachedTrace::new(worker_trace);
                observability::trace_scope!(
                    TRACE_TARGET,
                    "S3HyperBody::streaming",
                    "read_chunk_size={}",
                    read_chunk_size
                );
                let mut body = body;
                let mut first_frame = true;
                loop {
                    let next = match first_read.take() {
                        Some(first) => Ok(first.into_outcome()),
                        None => {
                            #[cfg(test)]
                            contracts::testing::before_outgoing_read(worker_ids.host_id());
                            body.next_chunk(read_chunk_size)
                                .map(|chunk| (chunk, body.is_complete()))
                        }
                    }
                    .and_then(|(chunk, complete)| {
                        if !complete && chunk.as_ref().is_none_or(|chunk| chunk.as_ref().is_empty())
                        {
                            Err(ServerError::InternalError {
                                reason: "outgoing worker made no progress without verified EOF"
                                    .to_string(),
                            })
                        } else {
                            Ok((chunk, complete))
                        }
                    });
                    match next {
                        Ok((Some(chunk), complete)) => {
                            if tx
                                .blocking_send(Ok(Some((Bytes::from_owner(chunk), complete))))
                                .is_err()
                            {
                                break;
                            }
                            if complete {
                                break;
                            }
                            if first_frame {
                                first_frame = false;
                                if resume_worker_rx.recv().is_err() {
                                    break;
                                }
                            }
                        }
                        Ok((None, _)) => {
                            let _ = tx.blocking_send(Ok(None));
                            break;
                        }
                        Err(err) => {
                            let _ = tx.blocking_send(Err(ReadWorkerFailure::Read(err)));
                            break;
                        }
                    }
                }
            }));
            if let Err(payload) = outcome {
                let _ = tx.blocking_send(Err(ReadWorkerFailure::Panic(OutgoingWorkerPanic {
                    _payload: std::sync::Mutex::new(payload),
                })));
            }
            drop(_lifetime);
            #[cfg(test)]
            contracts::testing::outgoing_worker_finished(worker_ids.host_id());
        });

        Self {
            state: S3HyperBodyState::Streaming(StreamingHyperBodyState {
                rx,
                resume_worker_after_first_frame,
                first_frame_returned: false,
                terminal: empty_complete,
            }),
            commit_signal,
            trace: Some(trace),
            lifetime,
        }
    }

    fn commit_signal(&self) -> Option<Arc<contracts::transport::CommitSignal>> {
        self.commit_signal.clone()
    }

    pub(crate) fn retain_unread_request_body(&mut self, body: Incoming) {
        let mut unread = self
            .lifetime
            .unread_request_body
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        debug_assert!(unread.is_none());
        *unread = Some(body);
    }
}

impl Body for S3HyperBody {
    type Data = Bytes;
    type Error = ServerError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        if this.lifetime.is_head_suppressed() {
            if let Some(trace) = this.trace.as_mut() {
                trace.emit_finish("head_suppressed");
            }
            return Poll::Ready(None);
        }
        match &mut this.state {
            S3HyperBodyState::Buffered(bytes) => match bytes.take() {
                Some(bytes) if !bytes.is_empty() => {
                    this.lifetime.source_completed();
                    if let Some(trace) = this.trace.as_mut() {
                        trace.record_bytes(bytes.len());
                    }
                    Poll::Ready(Some(Ok(Frame::data(bytes))))
                }
                _ => {
                    this.lifetime.source_completed();
                    if let Some(trace) = this.trace.as_mut() {
                        trace.emit_finish("complete");
                    }
                    Poll::Ready(None)
                }
            },
            S3HyperBodyState::Streaming(streaming) => {
                if streaming.terminal {
                    return Poll::Ready(None);
                }
                if streaming.first_frame_returned {
                    if let Some(resume) = streaming.resume_worker_after_first_frame.take() {
                        let _ = resume.send(());
                    }
                }
                let message = match Pin::new(&mut streaming.rx).poll_recv(cx) {
                    Poll::Ready(None) => {
                        let _ = observability::event_in_context(
                            &this.lifetime.owner.meta().context,
                            TRACE_TARGET,
                            "response_worker_terminated",
                            Some(format_args!("terminal_outcome=missing")),
                        );
                        Err(ReadWorkerFailure::Terminated)
                    }
                    Poll::Ready(Some(message)) => message,
                    Poll::Pending => return Poll::Pending,
                };
                match message {
                    Ok(Some((bytes, complete))) => {
                        streaming.first_frame_returned = true;
                        streaming.terminal = complete;
                        if complete {
                            this.lifetime.source_completed();
                        }
                        if let Some(trace) = this.trace.as_mut() {
                            trace.record_bytes(bytes.len());
                            if complete {
                                trace.emit_finish("complete");
                            }
                        }
                        Poll::Ready(Some(Ok(Frame::data(bytes))))
                    }
                    Err(failure) => {
                        streaming.terminal = true;
                        // Hyper can poll the body on a different thread from
                        // the dispatcher. Scope both abort events to this GET.
                        let _trace = observability::AttachedTrace::new(
                            this.lifetime.owner.meta().context.clone(),
                        );
                        let err = if let Some(signal) = this.commit_signal.as_ref() {
                            let mapped = contracts::abort_response(
                                signal,
                                failure,
                                this.lifetime.status_code,
                            );
                            if let Some(trace) = this.trace.as_mut() {
                                trace.emit_error_diagnostic(mapped.diagnostic());
                            }
                            this.lifetime.abort.get_or_init(|| mapped);
                            ServerError::InternalError {
                                reason: "outgoing response aborted".to_string(),
                            }
                        } else {
                            match failure {
                                ReadWorkerFailure::Read(error) => error,
                                ReadWorkerFailure::Panic(_) => ServerError::InternalError {
                                    reason: "response read worker panicked".to_string(),
                                },
                                ReadWorkerFailure::Terminated => ServerError::InternalError {
                                    reason:
                                        "response read worker terminated without a terminal outcome"
                                            .to_string(),
                                },
                            }
                        };
                        if let Some(trace) = this.trace.as_mut() {
                            trace.emit_error(&err);
                        }
                        Poll::Ready(Some(Err(err)))
                    }
                    Ok(None) => {
                        streaming.terminal = true;
                        this.lifetime.source_completed();
                        if let Some(trace) = this.trace.as_mut() {
                            trace.emit_finish("complete");
                        }
                        Poll::Ready(None)
                    }
                }
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        match &self.state {
            S3HyperBodyState::Buffered(bytes) => bytes.is_none(),
            S3HyperBodyState::Streaming(streaming) => streaming.terminal,
        }
    }

    fn size_hint(&self) -> SizeHint {
        if self.trace.as_ref().is_some_and(|trace| trace.streaming) {
            return SizeHint::default();
        }
        match &self.state {
            S3HyperBodyState::Buffered(Some(bytes)) => SizeHint::with_exact(bytes.len() as u64),
            S3HyperBodyState::Buffered(None) => SizeHint::with_exact(0),
            S3HyperBodyState::Streaming(_) => SizeHint::default(),
        }
    }
}

impl Drop for S3HyperBody {
    fn drop(&mut self) {
        if let Some(signal) = self.commit_signal.as_ref() {
            signal.cancel();
        }
        let Some(trace) = self.trace.as_mut() else {
            return;
        };
        #[cfg(test)]
        contracts::testing::completed(
            trace.owner.meta().wire_ids.host_id(),
            contracts::testing::CompletionObservation::BodyDrop {
                status: trace.status_code,
                suppressed_head: self.lifetime.is_head_suppressed(),
                diagnostic_finished: trace.terminal_event_emitted,
            },
        );
        if trace.terminal_event_emitted {
            return;
        }
        let source_complete = match &self.state {
            S3HyperBodyState::Buffered(bytes) => bytes.is_none(),
            S3HyperBodyState::Streaming(streaming) => streaming.terminal,
        };
        if self.lifetime.is_head_suppressed() {
            trace.emit_finish("head_suppressed");
        } else if source_complete && trace.bytes_sent == trace.body_len {
            trace.emit_finish("complete");
        } else {
            trace.emit_finish("dropped");
        }
    }
}

impl HttpFrontend {
    /// Dispatch a standalone S3 request with a fresh identity.
    #[must_use]
    pub fn handle_s3_request(&self, request: S3Request) -> DispatchedResponse {
        self.handle_service_request(ServiceRequest::direct(request, self.host_id.clone()))
    }

    /// Dispatch the request from the listener. Neither the parsed request nor
    /// its identity can be supplied independently by the worker.
    ///
    /// ```compile_fail,E0061
    /// use server_http::http::{HttpFrontend, request::ServiceRequest};
    /// fn dispatch(frontend: &HttpFrontend, first: ServiceRequest, second: ServiceRequest) {
    ///     frontend.handle_service_request(second, first.trace());
    /// }
    /// ```
    ///
    /// ```compile_fail,E0308
    /// use server_http::http::{HttpFrontend, request::S3Request};
    /// fn dispatch(frontend: &HttpFrontend, unbound: S3Request) {
    ///     frontend.handle_service_request(unbound);
    /// }
    /// ```
    #[must_use]
    pub fn handle_service_request(&self, request: ServiceRequest) -> DispatchedResponse {
        let context = request.context();
        let _trace = observability::AttachedTrace::new(context.context.clone());
        let s3req = request.request();
        let endpoint = request.endpoint();
        if endpoint == EndpointKind::StsOnly {
            return DispatchedResponse::legacy(
                self.handle_sts_request(s3req, &context.wire_ids),
                context,
            );
        }
        let wire_ids = &context.wire_ids;
        let query = context.query;
        observability::trace_scope!(
            TRACE_TARGET,
            "HttpFrontend::handle_s3_request",
            "method={} path={:?} has_query={} query_params={} sigv4_query={}",
            s3req.method,
            s3req.path(),
            query.has_query(),
            query.param_count(),
            query.has_sigv4_params()
        );
        // Route first to detect OPTIONS requests (which bypass auth).
        let operation = {
            observability::trace_scope!(
                TRACE_TARGET,
                "HttpFrontend::route_request",
                "method={} path={:?} has_query={} query_params={} sigv4_query={}",
                s3req.method.as_str(),
                s3req.path(),
                query.has_query(),
                query.param_count(),
                query.has_sigv4_params()
            );
            match route_buffered(&request) {
                Ok(op) => op,
                Err(BufferedRouteError::S3(failure)) => {
                    return self.routing_rejected(failure);
                }
                Err(BufferedRouteError::S3Control(S3ControlRouteError::InvalidUri { uri })) => {
                    return DispatchedResponse::legacy(
                        S3Response::s3_control_invalid_uri(&uri, wire_ids),
                        context,
                    );
                }
                Err(BufferedRouteError::S3Control(S3ControlRouteError::EmptyBadRequest)) => {
                    return DispatchedResponse::legacy(
                        S3Response::outer_empty_bad_request(),
                        context,
                    );
                }
                Err(BufferedRouteError::S3Control(S3ControlRouteError::FrontendBadRequest)) => {
                    return DispatchedResponse::legacy(
                        S3Response::s3_control_frontend_bad_request(wire_ids),
                        context,
                    );
                }
            }
        };

        match operation {
            BufferedRoute::Object(object) => contracts::handle_buffered(self, object),
            BufferedRoute::Legacy(legacy) => {
                DispatchedResponse::legacy(self.handle_legacy_service_request(legacy), context)
            }
        }
    }

    fn handle_legacy_service_request(&self, routed: LegacyRoute<'_>) -> S3Response {
        let legacy_xml = response::LegacyErrorXml::for_route(&routed);
        let (request, operation) = routed.into_parts();
        let s3req = request.request();
        let wire_ids = &request.context().wire_ids;
        // OPTIONS (preflight CORS) bypasses authentication.
        if let ServiceOperation::S3(LegacyOperation::OptionsRequest { ref bucket, .. }) = operation
        {
            let storage_route_admission = match self.coordinator.admit_storage_route_for_request() {
                Ok(admission) => admission,
                Err(err) => {
                    return S3Response::error_with_ids(&err, s3req.path(), wire_ids);
                }
            };
            return self.handle_options_request(s3req, &storage_route_admission, bucket, wire_ids);
        }
        if let ServiceOperation::S3Control(S3ControlOperation::Options) = &operation {
            return Self::handle_s3_control_options(s3req, wire_ids);
        }
        if let ServiceOperation::S3Control(S3ControlOperation::HeadBucketTags) = &operation {
            return S3Response::s3_control_head_method_not_allowed();
        }
        if let ServiceOperation::S3Control(S3ControlOperation::MethodNotAllowed { method }) =
            &operation
        {
            return S3Response::s3_control_method_not_allowed(method, wire_ids);
        }
        // AWS rejects complete absence of this required query member before
        // service-scope and HMAC checks. Present values, including invalid
        // ones, remain post-authentication validation in dispatch.
        if matches!(
            &operation,
            ServiceOperation::S3Control(S3ControlOperation::UntagResource { .. })
        ) && s3req.query_params_lossy("tagKeys").is_empty()
        {
            return S3Response::s3_control_error_with_ids(
                &xml::empty_s3_control_tag_set(),
                wire_ids,
            );
        }

        let is_s3_control = matches!(&operation, ServiceOperation::S3Control(_));
        let s3_operation = operation.s3();
        let actual_cors_bucket = s3_operation.and_then(LegacyOperation::bucket_name).cloned();
        let is_tagging_operation = matches!(
            s3_operation,
            Some(
                LegacyOperation::PutBucketTagging { .. }
                    | LegacyOperation::GetBucketTagging { .. }
                    | LegacyOperation::DeleteBucketTagging { .. }
                    | LegacyOperation::PutObjectTagging { .. }
                    | LegacyOperation::GetObjectTagging { .. }
                    | LegacyOperation::DeleteObjectTagging { .. }
            )
        );
        // AWS reveals the bucket region on the pinned header/presigned
        // credential errors for bucket-scoped requests to existing buckets.
        // A valid account-regional suffix also supplies the region hint for a
        // header-auth region error even when the bucket is missing. Object-
        // scoped requests and POST/streaming writes omit the header.
        let auth_error_bucket_region_bucket = if !is_tagging_operation
            && s3_operation.is_some_and(|operation| operation.object_key().is_none())
            && !matches!(s3_operation, Some(LegacyOperation::PostObject { .. }))
        {
            actual_cors_bucket.clone()
        } else {
            None
        };
        // AWS also reveals the bucket region on AccessDenied for the region
        // discovery surfaces — HeadBucket and ListObjects — in any auth mode
        // (probed anonymous and cross-account); bucket subresources and
        // other bucket-scoped writes omit it.
        let denied_bucket_region_bucket = match s3_operation {
            Some(LegacyOperation::HeadBucket { bucket })
            | Some(LegacyOperation::ListObjectsV1 { bucket })
            | Some(LegacyOperation::ListObjectsV2 { bucket }) => Some(bucket.clone()),
            _ => None,
        };
        let auth_bucket = s3_operation
            .and_then(LegacyOperation::bucket_name)
            .map(BucketName::as_str);
        let service_kind = operation.service_kind();
        let (auth, authentication_cors_source) = {
            observability::trace_scope!(
                TRACE_TARGET,
                "HttpFrontend::authenticate",
                "method={} path={:?}",
                s3req.method.as_str(),
                s3req.path()
            );
            if s3req.cors_origin().is_some() && is_tagging_operation {
                let tagging = s3_operation.expect("tagging operation selected");
                let bucket = tagging.bucket_name().expect("tagging operation has bucket");
                let scoped = if tagging.object_key().is_some() {
                    self.authenticate_object_with_cors(s3req, bucket, true)
                } else {
                    self.authenticate_bucket_with_cors(s3req, bucket)
                };
                let (result, source) = scoped.into_parts();
                match result {
                    Err(error)
                        if matches!(
                            source.selection(),
                            crate::coordinator::BucketCorsSelection::BeforeAcquisition
                        ) =>
                    {
                        let observation =
                            self.coordinator.admit_storage_route_for_request().ok().map(
                                |admission| {
                                    self.coordinator
                                        .bucket_region_presence_with_cors_on_admitted_route(
                                            &admission, bucket,
                                        )
                                },
                            );
                        if let Some(observation) = observation {
                            let (_, source) = observation.into_parts();
                            (Err(error), Some(source))
                        } else {
                            (Err(error), Some(source))
                        }
                    }
                    other => (other, Some(source)),
                }
            } else if is_tagging_operation {
                (
                    self.authenticate_with_region_presence(
                        s3req,
                        true,
                        RegionHintScope::None,
                        auth::SigningService::S3,
                        s3req.path(),
                        |_| crate::coordinator::BucketCorsResult::before_acquisition(Ok(false)),
                    )
                    .into_result(),
                    None,
                )
            } else {
                (
                    self.authenticate_for_service(s3req, auth_bucket, service_kind),
                    None,
                )
            }
        };
        let auth = auth.map_err(|error| match error {
            ServerError::WrongRegion {
                provided_region,
                expected_region,
                ..
            } if is_tagging_operation => ServerError::WrongRegion {
                provided_region,
                expected_region,
                bucket_region_header: false,
            },
            error => error,
        });
        let (result, mut storage_route_admission, dispatch_cors_source) = match auth {
            Ok(auth) => match self.coordinator.admit_storage_route_for_request() {
                Ok(admission) => {
                    let pre_dispatch = s3_operation
                        .and_then(LegacyOperation::bucket_name)
                        .map_or(Ok(()), |bucket| {
                            self.enforce_bucket_region(&admission, bucket, &auth)
                        })
                        .and_then(|()| self.reject_streaming_fallthrough(s3req));
                    match pre_dispatch {
                        Ok(()) => self.dispatch_service_with_owned_admission(
                            s3req, &auth, admission, operation,
                        ),
                        Err(error) => (Err(error), Some(admission), None),
                    }
                }
                Err(err) => (Err(err), None, None),
            },
            Err(err) => (Err(err), None, None),
        };
        let cors_source = dispatch_cors_source.or(authentication_cors_source);
        let auth_error_needs_bucket_region_lookup = !is_tagging_operation
            && matches!(
                &result,
                Err(ServerError::Auth(
                    auth::AuthError::UnexpectedSecurityToken { .. }
                        | auth::AuthError::UnknownAccessKey { .. }
                        | auth::AuthError::InvalidHeaderCredentialService { .. }
                        | auth::AuthError::InvalidQueryCredentialRegion { .. }
                        | auth::AuthError::InvalidQueryCredentialService { .. }
                ))
            );
        if auth_error_needs_bucket_region_lookup && storage_route_admission.is_none() {
            // The region header is optional enrichment of an already selected
            // authentication error. Route expiry must suppress that lookup,
            // never replace the AWS-facing authentication response.
            storage_route_admission = self.coordinator.admit_storage_route_for_request().ok();
        }
        let add_bucket_region_for_auth_error = auth_error_bucket_region_bucket
            .as_ref()
            .filter(|_| auth_error_needs_bucket_region_lookup)
            .is_some_and(|bucket| {
                storage_route_admission.as_ref().is_some_and(|admission| {
                    self.coordinator
                        .bucket_exists_on_admitted_route(admission, bucket)
                        .unwrap_or(false)
                })
            });
        let add_bucket_region_for_denied_discovery = denied_bucket_region_bucket
            .as_ref()
            .filter(|_| {
                matches!(
                    &result,
                    Err(err) if err.http_status() == 403 && err.s3_error_code() == "AccessDenied"
                )
            })
            .is_some_and(|bucket| {
                storage_route_admission.as_ref().is_some_and(|admission| {
                    self.coordinator
                        .bucket_exists_on_admitted_route(admission, bucket)
                        .unwrap_or(false)
                        || self.account_regional_bucket_region_is_known(bucket)
                })
            });
        let mut resp = {
            observability::trace_scope!(
                TRACE_TARGET,
                "HttpFrontend::map_dispatch_result",
                "method={} path={:?}",
                s3req.method.as_str(),
                s3req.path()
            );
            match result {
                Ok(resp) => resp,
                Err(ServerError::NotModified {
                    ref etag,
                    last_modified,
                }) => S3Response::not_modified(etag, last_modified),
                Err(ServerError::PreconditionFailed { condition }) => {
                    S3Response::precondition_failed_with_ids(condition, wire_ids)
                }
                Err(ref err @ ServerError::DeleteMarkerHit { .. }) => {
                    let mut resp = S3Response::error_with_ids(err, s3req.path(), wire_ids);
                    resp.headers
                        .push(("x-amz-delete-marker".to_string(), "true".to_string()));
                    resp
                }
                Err(ServerError::InvalidManagedEncryptionReadHeader { header }) => {
                    legacy_xml.read_header(header)
                }
                Err(ServerError::InvalidVersionId { argument_value }) => {
                    legacy_xml.invalid_version(argument_value)
                }
                Err(err) if is_s3_control => S3Response::s3_control_error_with_ids(&err, wire_ids),
                Err(err) => {
                    if err.http_status() >= 500 {
                        let _ = observability::event(
                            TRACE_TARGET,
                            "dispatch_internal_error",
                            Some(format_args!(
                                "method={} path={:?} status={} code={} cause_label={}",
                                s3req.method.as_str(),
                                s3req.path(),
                                err.http_status(),
                                err.s3_error_code(),
                                err.diagnostic_cause_label()
                            )),
                        );
                    }
                    S3Response::error_with_ids(&err, s3req.path(), wire_ids)
                }
            }
        };
        if (add_bucket_region_for_auth_error || add_bucket_region_for_denied_discovery)
            && !resp
                .headers
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("x-amz-bucket-region"))
        {
            resp.headers.push((
                "x-amz-bucket-region".to_string(),
                self.coordinator.region().to_string(),
            ));
        }

        // CORS response headers on actual (non-preflight) requests.
        if let Some(origin) = s3req.cors_origin() {
            if let Some(bucket) = actual_cors_bucket {
                #[cfg(test)]
                crate::http::contracts::testing::before_legacy_cors_enrichment(&self.host_id);
                if let Some(source) = cors_source.as_ref() {
                    match source.selection() {
                        crate::coordinator::BucketCorsSelection::FromBucketSnapshot(xml) => {
                            let (text, wire) = self
                                .actual_cors_headers_from_config(
                                    xml,
                                    &origin,
                                    s3req.method.as_str(),
                                )
                                .into_parts();
                            resp.headers.extend(text);
                            resp.wire_headers.extend(wire);
                            return resp;
                        }
                        crate::coordinator::BucketCorsSelection::MissingBucket
                        | crate::coordinator::BucketCorsSelection::EvidenceUnavailable
                        | crate::coordinator::BucketCorsSelection::AcquisitionUnknown => {
                            return resp;
                        }
                        crate::coordinator::BucketCorsSelection::BeforeAcquisition => {}
                    }
                }
                if storage_route_admission.is_none() {
                    // CORS is optional enrichment of the response selected
                    // above. In particular, route expiry must not replace an
                    // authentication error or permit an unadmitted metadata
                    // lookup while rendering it.
                    storage_route_admission =
                        self.coordinator.admit_storage_route_for_request().ok();
                }
                if let Some(admission) = storage_route_admission.as_ref() {
                    observability::trace_scope!(
                        TRACE_TARGET,
                        "HttpFrontend::apply_actual_cors",
                        "method={} path={:?} bucket={:?}",
                        s3req.method.as_str(),
                        s3req.path(),
                        bucket
                    );
                    self.apply_cors_headers(
                        admission,
                        &mut resp,
                        &bucket,
                        &origin,
                        s3req.method.as_str(),
                    );
                }
            }
        }

        resp
    }

    fn handle_s3_control_options(req: &S3Request, wire_ids: &WireResponseIds) -> S3Response {
        if req.header("origin").is_none() {
            return S3Response::s3_control_options_missing_origin(wire_ids);
        }
        let requested_method = match req.header("access-control-request-method") {
            Some(method) => method,
            None => return S3Response::s3_control_options_missing_origin(wire_ids),
        };
        S3Response::s3_control_cors_bucket_not_found(requested_method, wire_ids)
    }

    /// Handle an OPTIONS (CORS preflight) request. No auth required.
    fn handle_options_request(
        &self,
        req: &S3Request,
        storage_route_admission: &storage::StorageClusterRouteAdmission,
        bucket: &BucketName,
        wire_ids: &WireResponseIds,
    ) -> S3Response {
        let origin = match req.cors_origin() {
            Some(o) => o,
            None => {
                return S3Response::error_with_ids(
                    &ServerError::InvalidRequest {
                        reason: "Insufficient information. Origin request header needed."
                            .to_string(),
                    },
                    req.path(),
                    wire_ids,
                );
            }
        };

        let request_method = match req.header("access-control-request-method") {
            Some(m) => m,
            None => return S3Response::forbidden_with_ids(wire_ids),
        };

        // Load CORS config
        let cors_config_xml = match self
            .coordinator
            .load_bucket_cors_config(storage_route_admission, bucket)
        {
            Ok(Some(xml)) => xml,
            Ok(None) => return S3Response::cors_not_enabled(request_method, wire_ids),
            Err(ServerError::BucketNotFound { .. }) => {
                return S3Response::cors_bucket_not_found(request_method, wire_ids);
            }
            Err(err) => return S3Response::error_with_ids(&err, req.path(), wire_ids),
        };
        let config = match crate::http::xml::parse_cors_config_xml(cors_config_xml.as_bytes()) {
            Ok(c) => c,
            Err(_) => return S3Response::forbidden_with_ids(wire_ids),
        };

        let request_headers_raw = req
            .raw_header_values("access-control-request-headers")
            .next();
        let parsed_headers = match request_headers_raw
            .map(crate::cors::PreflightRequestedHeaders::parse)
            .transpose()
        {
            Ok(Some(headers)) => headers,
            Ok(None) => crate::cors::PreflightRequestedHeaders::default(),
            Err(offending) => {
                return S3Response::cors_invalid_requested_headers(
                    &request::latin1_header_text(offending),
                    wire_ids,
                );
            }
        };
        let request_headers: Vec<&str> = parsed_headers.names().collect();

        match crate::cors::find_matching_rule(
            &config,
            origin.text(),
            request_method,
            &request_headers,
        ) {
            Some(m) => {
                let headers = crate::cors::preflight_response_headers(
                    m.rule,
                    &origin,
                    m.matched_origin,
                    &parsed_headers,
                );
                let mut resp = S3Response::cors_preflight();
                let (text, wire) = headers.into_parts();
                resp.headers.extend(text);
                resp.wire_headers.extend(wire);
                resp
            }
            None => S3Response::cors_request_not_allowed(request_method, wire_ids),
        }
    }

    /// Apply CORS headers to an actual (non-preflight) response if the request
    /// has an Origin header and a matching CORS rule exists.
    pub(crate) fn actual_cors_headers(
        &self,
        storage_route_admission: &storage::StorageClusterRouteAdmission,
        bucket: &BucketName,
        origin: &request::CorsOrigin,
        method: &str,
    ) -> crate::cors::ActualCorsHeaders {
        #[cfg(test)]
        self.actual_cors_metadata_lookup_count
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let cors_config_xml = match self
            .coordinator
            .load_bucket_cors_config(storage_route_admission, bucket)
        {
            Ok(Some(xml)) => xml,
            _ => return crate::cors::ActualCorsHeaders::default(),
        };
        self.actual_cors_headers_from_config(Some(&cors_config_xml), origin, method)
    }

    pub(crate) fn actual_cors_headers_from_config(
        &self,
        cors_config_xml: Option<&str>,
        origin: &request::CorsOrigin,
        method: &str,
    ) -> crate::cors::ActualCorsHeaders {
        let Some(cors_config_xml) = cors_config_xml else {
            return crate::cors::ActualCorsHeaders::default();
        };
        let config = match crate::http::xml::parse_cors_config_xml(cors_config_xml.as_bytes()) {
            Ok(c) => c,
            Err(_) => return crate::cors::ActualCorsHeaders::default(),
        };

        if let Some(m) = crate::cors::find_matching_rule(&config, origin.text(), method, &[]) {
            crate::cors::actual_response_headers(m.rule, origin, m.matched_origin)
        } else {
            crate::cors::ActualCorsHeaders::default()
        }
    }

    #[cfg(test)]
    pub(crate) fn test_actual_cors_metadata_lookup_count(&self) -> usize {
        self.actual_cors_metadata_lookup_count
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    fn apply_cors_headers(
        &self,
        storage_route_admission: &storage::StorageClusterRouteAdmission,
        resp: &mut S3Response,
        bucket: &BucketName,
        origin: &request::CorsOrigin,
        method: &str,
    ) {
        let (text, wire) = self
            .actual_cors_headers(storage_route_admission, bucket, origin, method)
            .into_parts();
        resp.headers.extend(text);
        resp.wire_headers.extend(wire);
    }

    fn authenticated_account(
        auth: &AuthContext,
    ) -> Result<&s3_types::AccountIdentity, ServerError> {
        auth.identity
            .as_ref()
            .map(auth::AuthenticatedIdentity::account)
            .ok_or(ServerError::AccessDenied)
    }

    fn account_regional_bucket_region_is_known(&self, bucket: &BucketName) -> bool {
        parse_account_regional_bucket_name(bucket.as_str())
            .is_some_and(|name| name.region() == self.coordinator.region())
    }
}

fn auth_type_condition_value(mode: AuthMode) -> Option<&'static str> {
    match mode {
        AuthMode::HeaderSigV4 => Some("REST-HEADER"),
        AuthMode::PresignedSigV4 => Some("REST-QUERY-STRING"),
        AuthMode::PostSigV4 => Some("POST"),
        AuthMode::Anonymous => None,
    }
}

fn signature_version_condition_value(mode: AuthMode) -> Option<&'static str> {
    match mode {
        AuthMode::HeaderSigV4 | AuthMode::PresignedSigV4 | AuthMode::PostSigV4 => {
            Some("AWS4-HMAC-SHA256")
        }
        AuthMode::Anonymous => None,
    }
}

fn signature_age_millis(auth: &AuthContext, req: &S3Request) -> Option<u64> {
    if !matches!(auth.mode, AuthMode::PresignedSigV4 | AuthMode::PostSigV4) {
        return None;
    }
    let signed_epoch_seconds = auth.request_epoch_secs?;
    Some(
        req.request_epoch_seconds()
            .saturating_sub(signed_epoch_seconds)
            .saturating_mul(1000),
    )
}

impl HttpFrontend {
    fn requester_from_auth(
        &self,
        auth: &AuthContext,
        req: &S3Request,
    ) -> Result<crate::coordinator::Requester, ServerError> {
        self.admit_requester(auth, req)
            .map_err(|_| ServerError::AccessDenied)
    }

    fn admit_requester(
        &self,
        auth: &AuthContext,
        req: &S3Request,
    ) -> Result<crate::coordinator::Requester, auth::UnsupportedAuthorizationIdentity> {
        let supported = auth::ConfiguredOrAnonymousAuth::try_from(auth)?;
        Ok(crate::coordinator::Requester::from_auth(supported)
            .with_source_ip(req.source_ip())
            .with_request_epoch_seconds(Some(req.request_epoch_seconds()))
            .with_secure_transport(Some(req.transport_security.is_secure()))
            .with_requested_region(Some(self.coordinator.region().to_string()))
            .with_referer(req.header("referer").map(str::to_string))
            .with_auth_type(auth_type_condition_value(auth.mode))
            .with_signature_version(signature_version_condition_value(auth.mode))
            .with_signature_age_millis(signature_age_millis(auth, req))
            .with_tls_version(
                req.tls_version
                    .map(|version| version.policy_value().to_string()),
            )
            .with_content_sha256(req.header("x-amz-content-sha256").map(str::to_string)))
    }

    fn map_auth_error(error: auth::AuthError) -> ServerError {
        match error {
            auth::AuthError::IdentityProviderFailure(error) => ServerError::IdentityProvider(error),
            error => ServerError::Auth(error),
        }
    }

    fn find_account_by_canonical_user_id(
        &self,
        canonical_user_id: &s3_types::CanonicalUserId,
    ) -> Result<Option<s3_types::AccountIdentity>, ServerError> {
        self.identity_provider
            .find_account_by_canonical_user_id(canonical_user_id)
            .map_err(ServerError::IdentityProvider)
    }

    fn acl_owner_display_name(
        &self,
        owner_principal: &str,
        owner_canonical_id: &s3_types::CanonicalUserId,
    ) -> Result<String, ServerError> {
        Ok(self
            .find_account_by_canonical_user_id(owner_canonical_id)?
            .map(|account| account.display_name().to_string())
            .unwrap_or_else(|| owner_principal.to_string()))
    }

    fn render_acl_grants(
        &self,
        owner_principal: &str,
        owner_canonical_id: &s3_types::CanonicalUserId,
        acl_grants: &s3_types::AclGrants,
    ) -> Result<(String, Vec<xml::RenderedAclGrant>), ServerError> {
        let owner_display_name =
            self.acl_owner_display_name(owner_principal, owner_canonical_id)?;
        let grants = acl_grants
            .iter()
            .map(|grant| {
                let display_name = match grant.grantee() {
                    s3_types::AclGrantee::CanonicalUser(id) if id == owner_canonical_id => {
                        Some(owner_display_name.clone())
                    }
                    s3_types::AclGrantee::CanonicalUser(id) => self
                        .find_account_by_canonical_user_id(id)?
                        .map(|account| account.display_name().to_string()),
                    s3_types::AclGrantee::AllUsers
                    | s3_types::AclGrantee::AuthenticatedUsers
                    | s3_types::AclGrantee::LogDelivery => None,
                };
                Ok(xml::RenderedAclGrant {
                    grantee: grant.grantee().clone(),
                    permission: grant.permission(),
                    display_name,
                })
            })
            .collect::<Result<Vec<_>, ServerError>>()?;
        Ok((owner_display_name, grants))
    }

    fn render_multipart_uploads(
        &self,
        result: crate::coordinator::ListMultipartUploadsResult,
    ) -> Result<xml::RenderedListMultipartUploadsResult, ServerError> {
        let (next_key_marker, next_upload_id_marker) = match result.next_marker {
            Some(crate::coordinator::ListMultipartUploadsNextMarker::Upload { key, upload_id }) => {
                (Some(key), Some(upload_id.to_string()))
            }
            Some(crate::coordinator::ListMultipartUploadsNextMarker::CommonPrefix) => {
                (Some(String::new()), Some(String::new()))
            }
            None => (None, None),
        };
        let uploads = result
            .uploads
            .into_iter()
            .map(|upload| {
                let owner = xml::RenderedCanonicalUser {
                    canonical_id: upload.owner.canonical_id.clone(),
                    display_name: None,
                };
                let initiator = xml::RenderedCanonicalUser {
                    canonical_id: upload.initiator.canonical_id.clone(),
                    display_name: self
                        .find_account_by_canonical_user_id(&upload.initiator.canonical_id)?
                        .map(|account| account.display_name().to_string()),
                };
                Ok(xml::RenderedMultipartUploadEntry {
                    key: upload.key,
                    upload_id: upload.upload_id.to_string(),
                    initiated: upload.initiated,
                    owner,
                    initiator,
                    checksum_algorithm: upload.checksum_algorithm,
                    checksum_type: upload.checksum_type,
                })
            })
            .collect::<Result<Vec<_>, ServerError>>()?;
        Ok(xml::RenderedListMultipartUploadsResult {
            uploads,
            common_prefixes: result.common_prefixes,
            is_truncated: result.is_truncated,
            next_key_marker,
            next_upload_id_marker,
        })
    }

    fn dispatch_service_with_owned_admission(
        &self,
        req: &S3Request,
        auth: &AuthContext,
        storage_route_admission: storage::StorageClusterRouteAdmission,
        operation: ServiceOperation<LegacyOperation<'_>>,
    ) -> (
        Result<S3Response, ServerError>,
        Option<storage::StorageClusterRouteAdmission>,
        Option<crate::coordinator::BucketCorsSource>,
    ) {
        match operation {
            ServiceOperation::S3(LegacyOperation::DeleteObjects { bucket }) => {
                drop(storage_route_admission);
                (self.dispatch_delete_objects(req, auth, &bucket), None, None)
            }
            ServiceOperation::S3(operation) => {
                let (result, source) = self.dispatch_routed_on_admitted_route(
                    req,
                    auth,
                    &storage_route_admission,
                    operation,
                );
                (result, Some(storage_route_admission), source)
            }
            ServiceOperation::S3Control(operation) => {
                let result =
                    self.dispatch_s3_control(req, auth, &storage_route_admission, operation);
                (result, Some(storage_route_admission), None)
            }
        }
    }

    fn dispatch_s3_control(
        &self,
        req: &S3Request,
        auth: &AuthContext,
        storage_route_admission: &storage::StorageClusterRouteAdmission,
        operation: S3ControlOperation,
    ) -> Result<S3Response, ServerError> {
        observability::trace_scope!(
            TRACE_TARGET,
            "HttpFrontend::dispatch_s3_control",
            "method={} path={:?} op={:?} principal={:?}",
            req.method.as_str(),
            req.path(),
            operation,
            auth.configured_principal()
        );
        let expected_bucket_owner = expected_bucket_owner(req);
        match operation {
            S3ControlOperation::ListTagsForResource { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                let control = crate::coordinator::BucketTagControlRequest {
                    bucket: bucket_request(&bucket, requester, expected_bucket_owner)?,
                };
                let tags = self
                    .coordinator
                    .get_bucket_tags_for_control_action_on_admitted_route(
                        storage_route_admission,
                        &control,
                        &[],
                        crate::coordinator::BucketTagControlAction::ListTagsForResource,
                    )?
                    .map(xml::TagSet::from_aws_tag_set)
                    .unwrap_or_else(|| xml::TagSet::empty(s3_types::MAX_BUCKET_TAGS));
                Ok(S3Response::list_tags_for_resource(
                    tags.to_list_tags_for_resource_xml(),
                ))
            }
            S3ControlOperation::TagResource { bucket } => {
                let tags = xml::TagSet::parse_tag_resource_xml(&req.body)?;
                let request_tags = tags.clone().into_vec();
                let requester = self.requester_from_auth(auth, req)?;
                let control = crate::coordinator::BucketTagControlRequest {
                    bucket: bucket_request(&bucket, requester, expected_bucket_owner)?,
                };
                let existing_tags = self
                    .coordinator
                    .get_bucket_tags_for_control_action_on_admitted_route(
                        storage_route_admission,
                        &control,
                        request_tags.as_slice(),
                        crate::coordinator::BucketTagControlAction::TagResource,
                    )?
                    .map(xml::TagSet::from_aws_tag_set)
                    .unwrap_or_else(|| xml::TagSet::empty(s3_types::MAX_BUCKET_TAGS));
                let merged_tags = existing_tags.merge(&tags)?;
                self.coordinator
                    .put_bucket_tags_for_tag_resource_on_admitted_route(
                        storage_route_admission,
                        &crate::coordinator::PutBucketTagControlRequest {
                            control,
                            tags: merged_tags.as_aws_tag_set().clone(),
                            request_tags: request_tags.as_slice(),
                        },
                    )?;
                Ok(S3Response::tag_resource())
            }
            S3ControlOperation::UntagResource { bucket } => {
                let tag_keys = req
                    .query_params_lossy("tagKeys")
                    .into_iter()
                    .map(std::borrow::Cow::into_owned)
                    .collect::<Vec<_>>();
                validate_untag_resource_tag_key_members(&tag_keys)?;
                let request_tags = tag_keys
                    .iter()
                    .map(|key| (key.clone(), String::new()))
                    .collect::<Vec<_>>();
                let requester = self.requester_from_auth(auth, req)?;
                let control = crate::coordinator::BucketTagControlRequest {
                    bucket: bucket_request(&bucket, requester, expected_bucket_owner)?,
                };
                let existing_tags = self
                    .coordinator
                    .get_bucket_tags_for_control_action_on_admitted_route(
                        storage_route_admission,
                        &control,
                        request_tags.as_slice(),
                        crate::coordinator::BucketTagControlAction::UntagResource,
                    )?
                    .map(xml::TagSet::from_aws_tag_set)
                    .unwrap_or_else(|| xml::TagSet::empty(s3_types::MAX_BUCKET_TAGS));
                // AWS treats invalid-character and overlong keys as a successful
                // no-op when no resource tags exist. Once any tag exists, it
                // validates those values before applying the removal.
                if existing_tags.is_empty() {
                    return Ok(S3Response::untag_resource());
                }
                let tag_keys = validate_untag_resource_tag_key_values(tag_keys)?;
                let remaining_tags = existing_tags.remove_keys(&tag_keys);
                if remaining_tags.is_empty() {
                    self.coordinator
                        .delete_bucket_tags_for_untag_resource_on_admitted_route(
                            storage_route_admission,
                            &crate::coordinator::UntagBucketTagControlRequest {
                                control,
                                request_tags: request_tags.as_slice(),
                            },
                        )?;
                } else {
                    self.coordinator
                        .put_bucket_tags_for_untag_resource_on_admitted_route(
                            storage_route_admission,
                            &crate::coordinator::PutBucketTagsForUntagResourceRequest {
                                control,
                                tags: remaining_tags.as_aws_tag_set().clone(),
                                request_tags: request_tags.as_slice(),
                            },
                        )?;
                }
                Ok(S3Response::untag_resource())
            }
            S3ControlOperation::HeadBucketTags
            | S3ControlOperation::MethodNotAllowed { .. }
            | S3ControlOperation::Options => {
                unreachable!("S3 Control method-only operations are handled before authentication")
            }
        }
    }

    #[cfg(test)]
    fn dispatch_routed(
        &self,
        req: &S3Request,
        auth: &AuthContext,
        operation: LegacyOperation<'_>,
    ) -> Result<S3Response, ServerError> {
        let storage_route_admission = self.coordinator.admit_storage_route_for_request()?;
        self.dispatch_service_with_owned_admission(
            req,
            auth,
            storage_route_admission,
            ServiceOperation::S3(operation),
        )
        .0
    }

    fn dispatch_delete_objects(
        &self,
        req: &S3Request,
        auth: &AuthContext,
        bucket: &storage::BucketName,
    ) -> Result<S3Response, ServerError> {
        require_request_checksum(req, RequestChecksumRequirement::ContentMd5OrChecksumHeader)?;
        let bypass_governance = parse_bypass_governance_retention(req);
        let (xml_entries, quiet) = xml::parse_delete_objects_xml(&req.body)?;
        let requester = self.requester_from_auth(auth, req)?;
        let mut entries: Vec<crate::coordinator::DeleteEntry> = Vec::new();
        let mut validation_errors: Vec<crate::coordinator::DeleteError> = Vec::new();
        for e in &xml_entries {
            let version_id = match e.version_id.as_deref() {
                Some(raw_version_id) => match raw_version_id.parse::<VersionId>() {
                    Ok(version_id) => Some(version_id),
                    Err(s3_types::VersionIdParseError) => {
                        validation_errors.push(crate::coordinator::DeleteError {
                            key: e.key.to_string(),
                            version_id: Some(crate::coordinator::DeleteErrorVersionId::Raw(
                                raw_version_id.to_string(),
                            )),
                            code: "NoSuchVersion".to_string(),
                            message: "The specified version does not exist.".to_string(),
                        });
                        continue;
                    }
                },
                None => None,
            };
            let has_unsupported_form_fields = e.last_modified_time.is_some() || e.size.is_some();
            let has_unsupported_versioned_etag = version_id.is_some() && e.etag.is_some();
            if has_unsupported_form_fields || has_unsupported_versioned_etag {
                validation_errors.push(crate::coordinator::DeleteError {
                    key: e.key.to_string(),
                    version_id: version_id.map(Into::into),
                    code: "NotImplemented".to_string(),
                    message:
                        "A form field you provided implies functionality that is not implemented"
                            .to_string(),
                });
                continue;
            }

            let cond = match e.etag.as_deref() {
                Some(etag) => crate::conditional::DeleteCondition::from_delete_objects_etag(etag),
                None => crate::conditional::DeleteCondition::None,
            };
            entries.push(crate::coordinator::DeleteEntry {
                key: e.key.clone(),
                version_id,
                cond,
            });
        }
        let mut result = if entries.is_empty() {
            crate::coordinator::DeleteObjectsResult {
                deleted: Vec::new(),
                errors: Vec::new(),
            }
        } else {
            let request = crate::coordinator::DeleteObjectsRequest {
                bucket: bucket_request(bucket, requester, expected_bucket_owner(req))?,
                entries: &entries,
                bypass_governance,
            };
            self.coordinator.delete_objects(&request)?
        };
        result.errors.extend(validation_errors);
        Ok(S3Response::delete_objects(&result, quiet))
    }

    fn dispatch_routed_on_admitted_route(
        &self,
        req: &S3Request,
        auth: &AuthContext,
        storage_route_admission: &storage::StorageClusterRouteAdmission,
        operation: LegacyOperation<'_>,
    ) -> (
        Result<S3Response, ServerError>,
        Option<crate::coordinator::BucketCorsSource>,
    ) {
        let mut cors_source = None;
        let result = self.dispatch_routed_result_on_admitted_route(
            req,
            auth,
            storage_route_admission,
            operation,
            &mut cors_source,
        );
        (result, cors_source)
    }

    fn dispatch_routed_result_on_admitted_route(
        &self,
        req: &S3Request,
        auth: &AuthContext,
        storage_route_admission: &storage::StorageClusterRouteAdmission,
        operation: LegacyOperation<'_>,
        cors_source: &mut Option<crate::coordinator::BucketCorsSource>,
    ) -> Result<S3Response, ServerError> {
        observability::trace_scope!(
            TRACE_TARGET,
            "HttpFrontend::dispatch_routed",
            "method={} path={:?} op={:?} principal={:?}",
            req.method.as_str(),
            req.path(),
            operation,
            auth.configured_principal()
        );
        let expected_bucket_owner = expected_bucket_owner(req);
        // Dispatch to coordinator
        match operation {
            LegacyOperation::ListBuckets => {
                let requester = self.requester_from_auth(auth, req)?;
                let owner_account = Self::authenticated_account(auth)?;
                let prefix = req.query_param_lossy("prefix");
                let mut buckets = self.coordinator.list_buckets_on_admitted_route(
                    storage_route_admission,
                    &crate::coordinator::ListBucketsRequest { requester },
                )?;
                if let Some(ref prefix) = prefix {
                    buckets.retain(|bucket| bucket.name.as_str().starts_with(prefix.as_ref()));
                }
                Ok(S3Response::list_buckets(
                    &buckets,
                    owner_account.canonical_user_id(),
                    self.coordinator.region(),
                    prefix.as_deref(),
                ))
            }
            LegacyOperation::CreateBucket { bucket } => {
                let acl = parse_create_bucket_acl(req)?;
                let object_lock_enabled = parse_bucket_object_lock_enabled(
                    req.header("x-amz-bucket-object-lock-enabled"),
                )?;
                let namespace = parse_bucket_namespace(req, &bucket)?;
                let ownership = parse_bucket_ownership(req.header("x-amz-object-ownership"))?;
                let requester = self.requester_from_auth(auth, req)?;
                self.coordinator.create_bucket_on_admitted_route(
                    storage_route_admission,
                    &crate::coordinator::CreateBucketRequest {
                        name: bucket.clone(),
                        requester,
                        namespace,
                        acl,
                        ownership,
                        object_lock_enabled,
                    },
                )?;
                Ok(S3Response::create_bucket(bucket.as_str()))
            }
            LegacyOperation::DeleteBucket { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                self.coordinator.delete_bucket_on_admitted_route(
                    storage_route_admission,
                    &bucket_request(&bucket, requester, expected_bucket_owner)?,
                )?;
                Ok(S3Response::delete_bucket())
            }
            LegacyOperation::HeadBucket { bucket } => {
                let conceal_account_regional_missing =
                    if let Some(name) = parse_account_regional_bucket_name(bucket.as_str()) {
                        if name.region() != self.coordinator.region() {
                            return Ok(S3Response::head_bucket_region_redirect(name.region()));
                        }
                        !auth.identity.as_ref().is_some_and(|identity| {
                            identity.account().account_id() == Some(name.account_id())
                        })
                    } else {
                        false
                    };
                let requester = self.requester_from_auth(auth, req)?;
                let info = match self.coordinator.head_bucket_on_admitted_route(
                    storage_route_admission,
                    &bucket_request(&bucket, requester, expected_bucket_owner)?,
                ) {
                    Err(ServerError::BucketNotFound { .. }) if conceal_account_regional_missing => {
                        return Err(ServerError::AccessDenied);
                    }
                    result => result?,
                };
                Ok(S3Response::head_bucket(&info, self.coordinator.region()))
            }
            LegacyOperation::GetBucketLocation { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                self.coordinator.get_bucket_location_on_admitted_route(
                    storage_route_admission,
                    &bucket_request(&bucket, requester, expected_bucket_owner)?,
                )?;
                Ok(S3Response::get_bucket_location(self.coordinator.region()))
            }
            LegacyOperation::ListObjectsV1 { bucket } => {
                let prefix = req.query_param_lossy("prefix");
                let delimiter = req.query_param_lossy("delimiter").filter(|d| !d.is_empty());
                let marker = req.query_param_lossy("marker");
                let encoding_type = req.query_param_lossy("encoding-type");
                let allow_unordered = req.query_param_lossy("allow-unordered");
                if allow_unordered.is_some() && delimiter.is_some() {
                    return Err(ServerError::InvalidArgument {
                        reason: "allow-unordered is not supported with delimiter".to_string(),
                    });
                }
                let max_keys_param = req.query_param_lossy("max-keys");
                let max_keys: u32 = parse_max_keys(max_keys_param.as_deref())?;
                let requested_max_keys = max_keys_param
                    .as_deref()
                    .map(|value| parse_requested_max_keys(Some(value)))
                    .transpose()?;
                let requester = self.requester_from_auth(auth, req)?;

                let result = self.coordinator.list_objects_v2_on_admitted_route(
                    storage_route_admission,
                    &crate::coordinator::ListObjectsV2Request {
                        bucket: bucket_request(&bucket, requester, expected_bucket_owner)?,
                        prefix: prefix.as_deref(),
                        delimiter: delimiter.as_deref(),
                        continuation_token: marker.as_deref(),
                        max_keys,
                        requested_max_keys,
                    },
                )?;
                Ok(S3Response::list_objects_v1(
                    bucket.as_str(),
                    self.coordinator.region(),
                    prefix.as_deref(),
                    delimiter.as_deref(),
                    marker.as_deref(),
                    encoding_type.as_deref(),
                    max_keys,
                    &result,
                ))
            }
            LegacyOperation::ListObjectsV2 { bucket } => {
                let prefix = req.query_param_lossy("prefix");
                let delimiter = req.query_param_lossy("delimiter").filter(|d| !d.is_empty());
                let encoding_type = req.query_param_lossy("encoding-type");
                let fetch_owner = req
                    .query_param_lossy("fetch-owner")
                    .is_some_and(|v| v == "true" || v == "1" || v == "True");
                let allow_unordered = req.query_param_lossy("allow-unordered");
                if allow_unordered.is_some() && delimiter.is_some() {
                    return Err(ServerError::InvalidArgument {
                        reason: "allow-unordered is not supported with delimiter".to_string(),
                    });
                }

                let continuation_token_raw = req.query_param_lossy("continuation-token");
                // AWS rejects empty continuation-token with InvalidArgument
                if let Some(ref ct) = continuation_token_raw {
                    if ct.is_empty() {
                        return Err(ServerError::InvalidArgument {
                            reason: "The continuation token provided is incorrect".to_string(),
                        });
                    }
                }
                let start_after_raw = req.query_param_lossy("start-after");
                let continuation_token = continuation_token_raw
                    .as_deref()
                    .or(start_after_raw.as_deref())
                    .filter(|v| !v.is_empty());
                let max_keys_param = req.query_param_lossy("max-keys");
                let max_keys: u32 = parse_max_keys(max_keys_param.as_deref())?;
                let requested_max_keys = max_keys_param
                    .as_deref()
                    .map(|value| parse_requested_max_keys(Some(value)))
                    .transpose()?;
                let requester = self.requester_from_auth(auth, req)?;

                let result = self.coordinator.list_objects_v2_on_admitted_route(
                    storage_route_admission,
                    &crate::coordinator::ListObjectsV2Request {
                        bucket: bucket_request(&bucket, requester, expected_bucket_owner)?,
                        prefix: prefix.as_deref(),
                        delimiter: delimiter.as_deref(),
                        continuation_token,
                        max_keys,
                        requested_max_keys,
                    },
                )?;
                Ok(S3Response::list_objects_v2(
                    bucket.as_str(),
                    self.coordinator.region(),
                    prefix.as_deref(),
                    delimiter.as_deref(),
                    encoding_type.as_deref(),
                    continuation_token_raw.as_deref(),
                    start_after_raw.as_deref(),
                    fetch_owner,
                    max_keys,
                    &result,
                ))
            }
            LegacyOperation::CopyObject {
                bucket,
                key,
                source,
            } => {
                reject_copy_directory_features(req)?;
                let copy_source = source.value();
                let (src_bucket, src_key, src_version_id) = parse_copy_source_header(copy_source)?;
                let requester = self.requester_from_auth(auth, req)?;
                let source_sse_customer = parse_sse_customer_copy_source_request(req)?;
                let dst_sse_customer = parse_sse_customer_request(req)?;
                let destination_managed_encryption =
                    parse_managed_encryption_request(req, dst_sse_customer.is_some())?;
                let object_lock = parse_object_lock_headers(req)?;
                let acl = parse_put_object_write_acl(req)?;
                let src_cond = copy_source_condition_from_headers(req);
                let dst_cond = write_condition_from_headers(req)?;
                validate_write_request_header_section_size(req)
                    .map_err(WriteSizeError::diagnostic)?;
                let website_redirect_location = req
                    .raw_header_values(WEBSITE_REDIRECT_LOCATION_HEADER_NAME)
                    .next()
                    .map(request::latin1_header_text)
                    .as_deref()
                    .map(parse_website_redirect_location)
                    .transpose()?;
                // Parse metadata and checksum algorithm at the HTTP boundary
                // so the coordinator never sees raw headers.
                let replace_metadata;
                let replace_system_metadata;
                let replace_checksum_algo;
                let directive = match req.header("x-amz-metadata-directive") {
                    Some(d) if d.eq_ignore_ascii_case("REPLACE") => {
                        let (blob, system_metadata) =
                            parse_request_metadata_without_checksum_headers(
                                req.raw_headers()
                                    .iter()
                                    .map(|(name, value)| (name.as_str(), value.as_bytes())),
                            )?;
                        replace_metadata = blob;
                        replace_system_metadata = system_metadata;

                        // Parse checksum algorithm if present.
                        replace_checksum_algo = match req.header("x-amz-checksum-algorithm") {
                            None => None,
                            Some(v) => Some(parse_checksum_algorithm_header_value(v)?),
                        };

                        MetadataDirective::Replace {
                            metadata: &replace_metadata,
                            system_metadata: &replace_system_metadata,
                            checksum_algorithm: replace_checksum_algo,
                        }
                    }
                    Some(d) if d.eq_ignore_ascii_case("COPY") => MetadataDirective::CopyExplicit,
                    Some(other) => {
                        return Err(ServerError::InvalidArgument {
                            reason: format!("invalid x-amz-metadata-directive value: {other}"),
                        });
                    }
                    None => MetadataDirective::Copy,
                };
                // Parse inline tags before writing so invalid tags don't leave orphan objects
                let replace_tags = if req
                    .header("x-amz-tagging-directive")
                    .is_some_and(|d| d.eq_ignore_ascii_case("REPLACE"))
                {
                    if let Some(tagging_header) = req.header("x-amz-tagging") {
                        let tags = xml::parse_url_encoded_tags(tagging_header)
                            .map_err(xml::InlineTagError::into_legacy)?;
                        if tags.is_empty() {
                            None
                        } else {
                            Some(tags)
                        }
                    } else {
                        None
                    }
                } else {
                    None
                };
                let tagging = if req
                    .header("x-amz-tagging-directive")
                    .is_some_and(|d| d.eq_ignore_ascii_case("REPLACE"))
                {
                    TaggingDirective::Replace(
                        replace_tags.as_ref().map(xml::TagSet::as_aws_tag_set),
                    )
                } else {
                    TaggingDirective::Copy
                };
                let encryption = crate::coordinator::WriteEncryptionRequest::from_request_parts(
                    dst_sse_customer.as_ref(),
                    destination_managed_encryption,
                )?;
                let policy_context = put_object_policy_context_from_request(
                    PutObjectGrantHeaders::first(req),
                    replace_tags.as_ref().map(xml::TagSet::as_aws_tag_set),
                    Some((copy_source, directive.policy_condition_value())),
                    req.header(WEBSITE_REDIRECT_LOCATION_HEADER_NAME),
                    acl.policy_condition_value(),
                    encryption,
                    PutObjectConditionalHeaders::legacy(req),
                );
                let result = self.coordinator.copy_object_on_admitted_route(
                    storage_route_admission,
                    &CopyObjectRequest {
                        source: CopySource::new(
                            src_bucket,
                            src_key,
                            src_version_id,
                            &src_cond,
                            expected_source_bucket_owner(req),
                        ),
                        destination: object_request(
                            &bucket,
                            &key,
                            requester,
                            expected_bucket_owner,
                        )?,
                        dst_condition: &dst_cond,
                        directive,
                        website_redirect_location,
                        tagging,
                        acl,
                        policy_context,
                        source_sse_customer: source_sse_customer.as_ref(),
                        destination_encryption: encryption,
                        object_lock,
                    },
                )?;
                Ok(S3Response::copy_object(&result))
            }
            LegacyOperation::DeleteObject { bucket, key } => {
                let cond = delete_condition_from_headers(req)?;
                let vid = parse_version_id(req)?;
                let bypass_governance = parse_bypass_governance_retention(req);
                if vid.is_some() && !cond.is_empty() {
                    return Err(ServerError::NotImplemented {
                        feature:
                            "A header you provided implies functionality that is not implemented"
                                .to_string(),
                    });
                }
                let requester = self.requester_from_auth(auth, req)?;
                let result = self.coordinator.delete_object_on_admitted_route(
                    storage_route_admission,
                    &crate::coordinator::DeleteObjectRequest {
                        object: object_version_request(
                            &bucket,
                            &key,
                            vid,
                            requester,
                            expected_bucket_owner,
                        )?,
                        bypass_governance,
                        cond: &cond,
                    },
                )?;
                Ok(S3Response::delete_object(&result))
            }
            LegacyOperation::HeadObject { bucket, key } => {
                validate_read_encryption_headers(req).map_err(ReadEncryptionError::into_source)?;
                let sse_customer = parse_sse_customer_request(req)?;
                let cond = read_condition_from_headers(req);
                let vid = parse_version_id(req)?;
                let requester = self.requester_from_auth(auth, req)?;
                #[cfg(feature = "deep-tracing")]
                let trace = current_trace_context();
                if let Some(pn_str) = req.query_param_lossy("partNumber") {
                    let part_number = request::parse_part_number(pn_str.as_ref())?;
                    #[cfg(feature = "deep-tracing")]
                    let _ = observability::event_in_context(
                        &trace,
                        TRACE_TARGET,
                        "head_object_part_request",
                        Some(format_args!(
                            "bucket={:?} key={:?} version_id={:?} part_number={}",
                            bucket, key, vid, part_number
                        )),
                    );
                    let result = self.coordinator.head_object_part_on_admitted_route(
                        storage_route_admission,
                        &crate::coordinator::GetObjectPartRequest {
                            object: object_version_request(
                                &bucket,
                                &key,
                                vid,
                                requester,
                                expected_bucket_owner,
                            )?,
                            part_number,
                            cond: &cond,
                            sse_customer: sse_customer.as_ref(),
                        },
                    )?;
                    Ok(S3Response::head_object_part(&result))
                } else {
                    let result = self.coordinator.head_object_on_admitted_route(
                        storage_route_admission,
                        &crate::coordinator::GetObjectRequest {
                            object: object_version_request(
                                &bucket,
                                &key,
                                vid,
                                requester,
                                expected_bucket_owner,
                            )?,
                            cond: &cond,
                            sse_customer: sse_customer.as_ref(),
                        },
                    )?;
                    let checksum_mode = req.header("x-amz-checksum-mode");
                    Ok(S3Response::head_object(&result, checksum_mode))
                }
            }
            LegacyOperation::GetObjectAttributes { bucket, key } => {
                validate_read_encryption_headers(req).map_err(ReadEncryptionError::into_source)?;
                let sse_customer = parse_sse_customer_request(req)?;
                // Parse x-amz-object-attributes header (required, comma-separated).
                // The AWS Rust SDK may send one header per list element; accept both
                // repeated headers and comma-delimited header values.
                let attr_values: Vec<&str> = req.header_values("x-amz-object-attributes").collect();
                if attr_values.is_empty() {
                    return Err(ServerError::InvalidArgument {
                        reason: "missing required header: x-amz-object-attributes".to_string(),
                    });
                }
                let requested: Vec<&str> = attr_values
                    .into_iter()
                    .flat_map(|value| value.split(','))
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .collect();
                if requested.is_empty() {
                    return Err(ServerError::InvalidArgument {
                        reason: "missing required header: x-amz-object-attributes".to_string(),
                    });
                }
                for &attr in &requested {
                    if !xml::is_valid_object_attribute(attr) {
                        return Err(ServerError::InvalidArgument {
                            reason: format!("invalid object attribute: {attr}"),
                        });
                    }
                }
                let want_parts = requested.contains(&"ObjectParts");
                let max_parts = parse_u32_or_default(
                    req.header("x-amz-max-parts"),
                    1000,
                    "invalid x-amz-max-parts",
                )?;
                let part_number_marker = parse_optional_u32(
                    req.header("x-amz-part-number-marker"),
                    "x-amz-part-number-marker must be an integer",
                )?;

                let cond = read_condition_from_headers(req);
                let vid = parse_version_id(req)?;
                let requester_ctx = self.requester_from_auth(auth, req)?;
                let result = self.coordinator.get_object_attributes_on_admitted_route(
                    storage_route_admission,
                    &crate::coordinator::GetObjectAttributesRequest {
                        object: object_version_request(
                            &bucket,
                            &key,
                            vid,
                            requester_ctx,
                            expected_bucket_owner,
                        )?,
                        cond: &cond,
                        want_parts,
                        part_number_marker,
                        max_parts,
                        sse_customer: sse_customer.as_ref(),
                    },
                )?;
                let checksum_entries = result.system_metadata.checksum_header_pairs();
                // Extract checksum algorithm from metadata for per-part checksum XML elements.
                let obj_checksum_algo = result.system_metadata.checksum_algorithm();
                let body_xml = xml::get_object_attributes_xml(
                    &requested,
                    &result.etag,
                    result.size,
                    &checksum_entries,
                    result.object_parts.as_ref(),
                    obj_checksum_algo,
                );
                Ok(S3Response::get_object_attributes(
                    &body_xml,
                    result.last_modified,
                    result.version_id,
                ))
            }
            LegacyOperation::DeleteObjects { .. } => Err(ServerError::InternalError {
                reason: "DeleteObjects reached the borrowed route dispatcher".to_string(),
            }),
            LegacyOperation::PutBucketVersioning { bucket } => {
                validate_request_checksum_headers(req, true, true)?;
                let versioning_state = xml::parse_versioning_config_xml(&req.body)?;
                let requester = self.requester_from_auth(auth, req)?;
                self.coordinator.put_bucket_versioning_on_admitted_route(
                    storage_route_admission,
                    &crate::coordinator::PutBucketVersioningRequest {
                        bucket: bucket_request(&bucket, requester, expected_bucket_owner)?,
                        state: versioning_state,
                    },
                )?;
                Ok(S3Response::put_bucket_versioning())
            }
            LegacyOperation::GetBucketVersioning { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                let state = self.coordinator.get_bucket_versioning_on_admitted_route(
                    storage_route_admission,
                    &bucket_request(&bucket, requester, expected_bucket_owner)?,
                )?;
                Ok(S3Response::get_bucket_versioning(state))
            }
            LegacyOperation::PutBucketObjectLockConfiguration { bucket } => {
                require_request_checksum(
                    req,
                    RequestChecksumRequirement::ContentMd5OrChecksumHeader,
                )?;
                let config = xml::parse_bucket_object_lock_configuration_xml(&req.body)?;
                let requester = self.requester_from_auth(auth, req)?;
                self.coordinator
                    .put_bucket_object_lock_configuration_on_admitted_route(
                        storage_route_admission,
                        &crate::coordinator::PutBucketObjectLockConfigurationRequest {
                            bucket: bucket_request(&bucket, requester, expected_bucket_owner)?,
                            config,
                        },
                    )?;
                Ok(S3Response::put_bucket_object_lock_configuration())
            }
            LegacyOperation::GetBucketObjectLockConfiguration { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                let config = self
                    .coordinator
                    .get_bucket_object_lock_configuration_on_admitted_route(
                        storage_route_admission,
                        &bucket_request(&bucket, requester, expected_bucket_owner)?,
                    )?;
                Ok(S3Response::get_bucket_object_lock_configuration(config))
            }
            LegacyOperation::PutBucketEncryption { bucket } => {
                validate_request_checksum_headers(req, true, true)?;
                let config = xml::parse_bucket_encryption_xml(&req.body)?;
                let requester = self.requester_from_auth(auth, req)?;
                self.coordinator.put_bucket_encryption_on_admitted_route(
                    storage_route_admission,
                    &crate::coordinator::PutBucketEncryptionRequest {
                        bucket: bucket_request(&bucket, requester, expected_bucket_owner)?,
                        config,
                    },
                )?;
                Ok(S3Response::put_bucket_encryption())
            }
            LegacyOperation::GetBucketEncryption { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                let config = self.coordinator.get_bucket_encryption_on_admitted_route(
                    storage_route_admission,
                    &bucket_request(&bucket, requester, expected_bucket_owner)?,
                )?;
                Ok(S3Response::get_bucket_encryption(config))
            }
            LegacyOperation::DeleteBucketEncryption { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                self.coordinator
                    .delete_bucket_encryption_on_admitted_route(
                        storage_route_admission,
                        &bucket_request(&bucket, requester, expected_bucket_owner)?,
                    )?;
                Ok(S3Response::delete_bucket_encryption())
            }
            LegacyOperation::PostObject { .. } => {
                // POST Object is handled by the streaming path in serve.rs.
                // If it reaches dispatch_routed, something is wrong.
                Err(ServerError::InvalidRequest {
                    reason: "POST Object must use the streaming path".to_string(),
                })
            }
            LegacyOperation::PutBucketCors { bucket } => {
                require_request_checksum(
                    req,
                    RequestChecksumRequirement::ContentMd5OrChecksumHeader,
                )?;
                let config = xml::parse_cors_config_xml(&req.body)?;
                let config_xml = xml::get_cors_config_xml(&config);
                let requester = self.requester_from_auth(auth, req)?;
                self.coordinator.put_bucket_cors_on_admitted_route(
                    storage_route_admission,
                    &crate::coordinator::PutBucketConfigRequest {
                        bucket: bucket_request(&bucket, requester, expected_bucket_owner)?,
                        config: &config_xml,
                    },
                )?;
                Ok(S3Response::put_bucket_cors())
            }
            LegacyOperation::GetBucketCors { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                match self.coordinator.get_bucket_cors_on_admitted_route(
                    storage_route_admission,
                    &bucket_request(&bucket, requester, expected_bucket_owner)?,
                )? {
                    Some(config_xml) => Ok(S3Response::get_bucket_cors(&config_xml)),
                    None => Err(ServerError::NoSuchCorsConfiguration {
                        bucket: bucket.to_string(),
                    }),
                }
            }
            LegacyOperation::DeleteBucketCors { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                self.coordinator.delete_bucket_cors_on_admitted_route(
                    storage_route_admission,
                    &bucket_request(&bucket, requester, expected_bucket_owner)?,
                )?;
                Ok(S3Response::delete_bucket_cors())
            }
            LegacyOperation::PutBucketTagging { bucket } => {
                require_request_checksum(
                    req,
                    RequestChecksumRequirement::ContentMd5OrChecksumHeader,
                )?;
                let tags = xml::TagSet::parse_tagging_xml(&req.body, s3_types::MAX_BUCKET_TAGS)?;
                let requester = self.requester_from_auth(auth, req)?;
                let request = crate::coordinator::PutBucketTagsRequest {
                    bucket: bucket_request(&bucket, requester, expected_bucket_owner)?,
                    tags: tags.as_aws_tag_set().clone(),
                };
                if req.cors_origin().is_some() {
                    let (result, source) = self
                        .coordinator
                        .put_bucket_tags_with_cors_on_admitted_route(
                            storage_route_admission,
                            &request,
                        )
                        .into_parts();
                    *cors_source = Some(source);
                    result?;
                } else {
                    self.coordinator
                        .put_bucket_tags_on_admitted_route(storage_route_admission, &request)?;
                }
                Ok(S3Response::put_bucket_tagging())
            }
            LegacyOperation::GetBucketTagging { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                let request = bucket_request(&bucket, requester, expected_bucket_owner)?;
                let tags = if req.cors_origin().is_some() {
                    let (result, source) = self
                        .coordinator
                        .get_bucket_tags_with_cors_on_admitted_route(
                            storage_route_admission,
                            &request,
                        )
                        .into_parts();
                    *cors_source = Some(source);
                    result?
                } else {
                    self.coordinator
                        .get_bucket_tags_on_admitted_route(storage_route_admission, &request)?
                };
                match tags {
                    Some(tags) => Ok(S3Response::get_bucket_tagging(&tags.to_xml())),
                    None => Err(ServerError::NoSuchTagSet {
                        resource: bucket.to_string(),
                    }),
                }
            }
            LegacyOperation::DeleteBucketTagging { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                let request = bucket_request(&bucket, requester, expected_bucket_owner)?;
                if req.cors_origin().is_some() {
                    let (result, source) = self
                        .coordinator
                        .delete_bucket_tags_with_cors_on_admitted_route(
                            storage_route_admission,
                            &request,
                        )
                        .into_parts();
                    *cors_source = Some(source);
                    result?;
                } else {
                    self.coordinator
                        .delete_bucket_tags_on_admitted_route(storage_route_admission, &request)?;
                }
                Ok(S3Response::delete_bucket_tagging())
            }
            LegacyOperation::PutBucketAbac { bucket } => {
                require_request_checksum(
                    req,
                    RequestChecksumRequirement::ContentMd5OrChecksumHeader,
                )?;
                let enabled = xml::parse_bucket_abac_xml(&req.body)?;
                let requester = self.requester_from_auth(auth, req)?;
                self.coordinator.put_bucket_abac_on_admitted_route(
                    storage_route_admission,
                    &crate::coordinator::PutBucketAbacRequest {
                        bucket: bucket_request(&bucket, requester, expected_bucket_owner)?,
                        enabled,
                    },
                )?;
                Ok(S3Response::put_bucket_abac())
            }
            LegacyOperation::GetBucketAbac { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                let enabled = self.coordinator.get_bucket_abac_on_admitted_route(
                    storage_route_admission,
                    &bucket_request(&bucket, requester, expected_bucket_owner)?,
                )?;
                Ok(S3Response::get_bucket_abac(&xml::get_bucket_abac_xml(
                    enabled,
                )))
            }
            LegacyOperation::PutBucketLifecycle { bucket } => {
                require_request_checksum(req, RequestChecksumRequirement::PutBucketLifecycle)?;
                let config = ensure_lifecycle_rule_ids(
                    xml::parse_bucket_lifecycle_configuration_xml(&req.body)?,
                )?;
                let config_xml = xml::get_bucket_lifecycle_configuration_xml(&config);
                let requester = self.requester_from_auth(auth, req)?;
                self.coordinator.put_bucket_lifecycle_on_admitted_route(
                    storage_route_admission,
                    &crate::coordinator::PutBucketConfigRequest {
                        bucket: bucket_request(&bucket, requester, expected_bucket_owner)?,
                        config: &config_xml,
                    },
                )?;
                Ok(S3Response::put_bucket_lifecycle())
            }
            LegacyOperation::GetBucketLifecycle { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                match self.coordinator.get_bucket_lifecycle_on_admitted_route(
                    storage_route_admission,
                    &bucket_request(&bucket, requester, expected_bucket_owner)?,
                )? {
                    Some(config_xml) => Ok(S3Response::get_bucket_lifecycle(&config_xml)),
                    None => Err(ServerError::NoSuchLifecycleConfiguration {
                        bucket: bucket.to_string(),
                    }),
                }
            }
            LegacyOperation::DeleteBucketLifecycle { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                self.coordinator.delete_bucket_lifecycle_on_admitted_route(
                    storage_route_admission,
                    &bucket_request(&bucket, requester, expected_bucket_owner)?,
                )?;
                Ok(S3Response::delete_bucket_lifecycle())
            }
            LegacyOperation::PutObjectRetention { bucket, key } => {
                require_request_checksum(
                    req,
                    RequestChecksumRequirement::ContentMd5OrChecksumHeader,
                )?;
                let vid = parse_version_id(req)?;
                let retention = object_lock::retention_update(
                    &req.body,
                    storage::clock::current_time_millis(),
                )?;
                let bypass_governance = req
                    .header("x-amz-bypass-governance-retention")
                    .is_some_and(|value| value.eq_ignore_ascii_case("true"));
                let requester = self.requester_from_auth(auth, req)?;
                let version_id = self.coordinator.put_object_retention_on_admitted_route(
                    storage_route_admission,
                    &crate::coordinator::PutObjectRetentionRequest {
                        object: object_version_request(
                            &bucket,
                            &key,
                            vid,
                            requester,
                            expected_bucket_owner,
                        )?,
                        retention,
                        bypass_governance,
                    },
                )?;
                Ok(S3Response::put_object_retention(version_id))
            }
            LegacyOperation::GetObjectRetention { bucket, key } => {
                let vid = parse_version_id(req)?;
                let requester = self.requester_from_auth(auth, req)?;
                let retention = self.coordinator.get_object_retention_on_admitted_route(
                    storage_route_admission,
                    &object_version_request(&bucket, &key, vid, requester, expected_bucket_owner)?,
                )?;
                Ok(S3Response::get_object_retention(retention))
            }
            LegacyOperation::PutObjectLegalHold { bucket, key } => {
                require_request_checksum(
                    req,
                    RequestChecksumRequirement::ContentMd5OrChecksumHeader,
                )?;
                let vid = parse_version_id(req)?;
                let legal_hold = xml::parse_object_legal_hold_xml(&req.body)?;
                let requester = self.requester_from_auth(auth, req)?;
                let version_id = self.coordinator.put_object_legal_hold_on_admitted_route(
                    storage_route_admission,
                    &crate::coordinator::PutObjectLegalHoldRequest {
                        object: object_version_request(
                            &bucket,
                            &key,
                            vid,
                            requester,
                            expected_bucket_owner,
                        )?,
                        legal_hold,
                    },
                )?;
                Ok(S3Response::put_object_legal_hold(version_id))
            }
            LegacyOperation::GetObjectLegalHold { bucket, key } => {
                let vid = parse_version_id(req)?;
                let requester = self.requester_from_auth(auth, req)?;
                let legal_hold = self.coordinator.get_object_legal_hold_on_admitted_route(
                    storage_route_admission,
                    &object_version_request(&bucket, &key, vid, requester, expected_bucket_owner)?,
                )?;
                Ok(S3Response::get_object_legal_hold(legal_hold))
            }
            LegacyOperation::PutObjectTagging { bucket, key } => {
                validate_request_checksum_headers(req, true, true)?;
                let vid = parse_version_id(req)?;
                let tags = xml::TagSet::parse_object_tagging_xml(&req.body)?;
                let requester = self.requester_from_auth(auth, req)?;
                let request = crate::coordinator::PutObjectTagsRequest {
                    object: object_version_request(
                        &bucket,
                        &key,
                        vid,
                        requester,
                        expected_bucket_owner,
                    )?,
                    tags: tags.as_aws_tag_set(),
                };
                if req.cors_origin().is_some() {
                    let (result, source) = self
                        .coordinator
                        .put_object_tags_with_cors_on_admitted_route(
                            storage_route_admission,
                            &request,
                        )
                        .into_parts();
                    *cors_source = Some(source);
                    result?;
                } else {
                    self.coordinator
                        .put_object_tags_on_admitted_route(storage_route_admission, &request)?;
                }
                Ok(S3Response::put_object_tagging())
            }
            LegacyOperation::GetObjectTagging { bucket, key } => {
                let vid = parse_version_id(req)?;
                let requester = self.requester_from_auth(auth, req)?;
                let request =
                    object_version_request(&bucket, &key, vid, requester, expected_bucket_owner)?;
                let tags = if req.cors_origin().is_some() {
                    let (result, source) = self
                        .coordinator
                        .get_object_tags_with_cors_on_admitted_route(
                            storage_route_admission,
                            &request,
                        )
                        .into_parts();
                    *cors_source = Some(source);
                    result?
                } else {
                    self.coordinator
                        .get_object_tags_on_admitted_route(storage_route_admission, &request)?
                };
                Ok(S3Response::get_object_tagging(tags.as_ref()))
            }
            LegacyOperation::DeleteObjectTagging { bucket, key } => {
                let vid = parse_version_id(req)?;
                let requester = self.requester_from_auth(auth, req)?;
                let request =
                    object_version_request(&bucket, &key, vid, requester, expected_bucket_owner)?;
                if req.cors_origin().is_some() {
                    let (result, source) = self
                        .coordinator
                        .delete_object_tags_with_cors_on_admitted_route(
                            storage_route_admission,
                            &request,
                        )
                        .into_parts();
                    *cors_source = Some(source);
                    result?;
                } else {
                    self.coordinator
                        .delete_object_tags_on_admitted_route(storage_route_admission, &request)?;
                }
                Ok(S3Response::delete_object_tagging())
            }
            LegacyOperation::GetObjectAcl { bucket, key } => {
                let version_id = parse_version_id(req)?;
                let requester = self.requester_from_auth(auth, req)?;
                let result = self.coordinator.get_object_acl_on_admitted_route(
                    storage_route_admission,
                    &object_version_request(
                        &bucket,
                        &key,
                        version_id,
                        requester,
                        expected_bucket_owner,
                    )?,
                )?;
                let (owner_display_name, grants) = self.render_acl_grants(
                    &result.owner_principal,
                    &result.owner_canonical_id,
                    &result.acl_grants,
                )?;
                Ok(S3Response::get_object_acl(
                    &result,
                    &owner_display_name,
                    &grants,
                ))
            }
            LegacyOperation::PutObjectAcl { bucket, key } => {
                validate_request_checksum_headers(req, true, true)?;
                let version_id = parse_version_id(req)?;
                let requester = self.requester_from_auth(auth, req)?;
                let result_version_id = if req.header("x-amz-acl").is_some() {
                    if !req.body.is_empty() {
                        return Err(ServerError::InvalidArgument {
                            reason: "x-amz-acl cannot be combined with ACL XML body".to_string(),
                        });
                    }
                    if has_acl_grant_headers(req) {
                        return Err(canned_acl_and_header_grants_conflict());
                    }
                    let acl = parse_put_object_acl(req.header("x-amz-acl"));
                    self.coordinator.put_object_acl_on_admitted_route(
                        storage_route_admission,
                        &crate::coordinator::PutObjectAclRequest {
                            object: object_version_request(
                                &bucket,
                                &key,
                                version_id,
                                requester,
                                expected_bucket_owner,
                            )?,
                            acl: crate::coordinator::PutObjectAclInput::Canned(acl),
                            policy_context: crate::coordinator::PutObjectPolicyContext::default()
                                .with_default_canned_acl(acl.policy_condition_value()),
                        },
                    )?
                } else {
                    let acl_grants = parse_acl_grants(req)?;
                    self.coordinator.put_object_acl_on_admitted_route(
                        storage_route_admission,
                        &crate::coordinator::PutObjectAclRequest {
                            object: object_version_request(
                                &bucket,
                                &key,
                                version_id,
                                requester,
                                expected_bucket_owner,
                            )?,
                            acl: crate::coordinator::PutObjectAclInput::Grants(acl_grants),
                            policy_context: crate::coordinator::PutObjectPolicyContext::default()
                                .with_acl_grant_headers(
                                    req.header("x-amz-grant-read"),
                                    req.header("x-amz-grant-write"),
                                    req.header("x-amz-grant-read-acp"),
                                    req.header("x-amz-grant-write-acp"),
                                    req.header("x-amz-grant-full-control"),
                                ),
                        },
                    )?
                };
                Ok(S3Response::put_object_acl(result_version_id))
            }
            LegacyOperation::PutBucketPublicAccessBlock { bucket } => {
                validate_request_checksum_headers(req, true, true)?;
                let config = xml::parse_public_access_block_xml(&req.body)?;
                let requester = self.requester_from_auth(auth, req)?;
                self.coordinator
                    .put_bucket_public_access_block_on_admitted_route(
                        storage_route_admission,
                        &crate::coordinator::PutBucketPublicAccessBlockRequest {
                            bucket: bucket_request(&bucket, requester, expected_bucket_owner)?,
                            config,
                        },
                    )?;
                Ok(S3Response::put_bucket_public_access_block())
            }
            LegacyOperation::GetBucketPublicAccessBlock { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                match self
                    .coordinator
                    .get_bucket_public_access_block_on_admitted_route(
                        storage_route_admission,
                        &bucket_request(&bucket, requester, expected_bucket_owner)?,
                    )? {
                    Some(config) => Ok(S3Response::get_bucket_public_access_block(
                        &xml::get_public_access_block_xml(&config),
                    )),
                    None => Err(ServerError::NoSuchPublicAccessBlockConfiguration {
                        bucket: bucket.to_string(),
                    }),
                }
            }
            LegacyOperation::DeleteBucketPublicAccessBlock { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                self.coordinator
                    .delete_bucket_public_access_block_on_admitted_route(
                        storage_route_admission,
                        &bucket_request(&bucket, requester, expected_bucket_owner)?,
                    )?;
                Ok(S3Response::delete_bucket_public_access_block())
            }
            LegacyOperation::PutBucketOwnershipControls { bucket } => {
                validate_request_checksum_headers(req, true, true)?;
                let value = xml::parse_ownership_controls_xml(&req.body)?;
                let requester = self.requester_from_auth(auth, req)?;
                self.coordinator
                    .put_bucket_ownership_controls_on_admitted_route(
                        storage_route_admission,
                        &crate::coordinator::PutBucketOwnershipControlsRequest {
                            bucket: bucket_request(&bucket, requester, expected_bucket_owner)?,
                            config: value,
                        },
                    )?;
                Ok(S3Response::put_bucket_ownership_controls())
            }
            LegacyOperation::GetBucketOwnershipControls { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                match self
                    .coordinator
                    .get_bucket_ownership_controls_on_admitted_route(
                        storage_route_admission,
                        &bucket_request(&bucket, requester, expected_bucket_owner)?,
                    )? {
                    Some(config) => Ok(S3Response::get_bucket_ownership_controls(
                        &xml::get_ownership_controls_xml(&config),
                    )),
                    None => Err(ServerError::OwnershipControlsNotFound {
                        bucket: bucket.to_string(),
                    }),
                }
            }
            LegacyOperation::DeleteBucketOwnershipControls { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                self.coordinator
                    .delete_bucket_ownership_controls_on_admitted_route(
                        storage_route_admission,
                        &bucket_request(&bucket, requester, expected_bucket_owner)?,
                    )?;
                Ok(S3Response::delete_bucket_ownership_controls())
            }
            LegacyOperation::PutBucketPolicy { bucket } => {
                validate_request_checksum_headers(req, true, true)?;
                let policy =
                    std::str::from_utf8(&req.body).map_err(|_| ServerError::InvalidArgument {
                        reason: "invalid UTF-8 in bucket policy JSON body".to_string(),
                    })?;
                let confirm_remove_self_bucket_access = parse_confirm_remove_self_bucket_access(
                    req.header("x-amz-confirm-remove-self-bucket-access"),
                )?;
                let requester = self.requester_from_auth(auth, req)?;
                self.coordinator.put_bucket_policy_on_admitted_route(
                    storage_route_admission,
                    &crate::coordinator::PutBucketPolicyRequest {
                        bucket: bucket_request(&bucket, requester, expected_bucket_owner)?,
                        config: policy,
                        confirm_remove_self_bucket_access,
                    },
                )?;
                Ok(S3Response::put_bucket_policy())
            }
            LegacyOperation::GetBucketPolicy { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                match self.coordinator.get_bucket_policy_on_admitted_route(
                    storage_route_admission,
                    &bucket_request(&bucket, requester, expected_bucket_owner)?,
                )? {
                    Some(policy) => Ok(S3Response::get_bucket_policy(&policy)),
                    None => Err(ServerError::NoSuchBucketPolicy {
                        bucket: bucket.to_string(),
                    }),
                }
            }
            LegacyOperation::GetBucketPolicyStatus { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                let is_public = self
                    .coordinator
                    .get_bucket_policy_status_on_admitted_route(
                        storage_route_admission,
                        &bucket_request(&bucket, requester, expected_bucket_owner)?,
                    )?;
                Ok(S3Response::get_bucket_policy_status(is_public))
            }
            LegacyOperation::DeleteBucketPolicy { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                self.coordinator.delete_bucket_policy_on_admitted_route(
                    storage_route_admission,
                    &bucket_request(&bucket, requester, expected_bucket_owner)?,
                )?;
                Ok(S3Response::delete_bucket_policy())
            }
            LegacyOperation::GetBucketAcl { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                let result = self.coordinator.get_bucket_acl_on_admitted_route(
                    storage_route_admission,
                    &bucket_request(&bucket, requester, expected_bucket_owner)?,
                )?;
                let (owner_display_name, grants) = self.render_acl_grants(
                    &result.owner_principal,
                    &result.owner_canonical_id,
                    &result.acl_grants,
                )?;
                Ok(S3Response::get_bucket_acl(
                    &result,
                    &owner_display_name,
                    &grants,
                ))
            }
            LegacyOperation::PutBucketAcl { bucket } => {
                let requester = self.requester_from_auth(auth, req)?;
                let acl = if req.header("x-amz-acl").is_some() {
                    if !req.body.is_empty() {
                        return Err(ServerError::InvalidArgument {
                            reason: "x-amz-acl cannot be combined with ACL XML body".to_string(),
                        });
                    }
                    if has_acl_grant_headers(req) {
                        return Err(canned_acl_and_header_grants_conflict());
                    }
                    let acl = match parse_create_bucket_acl(req)? {
                        crate::coordinator::CreateBucketAcl::Canned(acl) => acl,
                        crate::coordinator::CreateBucketAcl::DefaultPrivate
                        | crate::coordinator::CreateBucketAcl::Grants(_) => {
                            unreachable!("x-amz-acl header must parse to a canned ACL")
                        }
                    };
                    crate::coordinator::PutBucketAclInput::Canned(acl)
                } else {
                    if !req.body.is_empty() && has_acl_grant_headers(req) {
                        return Err(acl_xml_and_header_grants_conflict());
                    }
                    crate::coordinator::PutBucketAclInput::Grants(parse_acl_grants(req)?)
                };
                let acl_req = crate::coordinator::PutBucketAclRequest {
                    bucket: bucket_request(&bucket, requester, expected_bucket_owner)?,
                    acl,
                    policy_context: if let Some(canned_acl) = req.header("x-amz-acl") {
                        crate::coordinator::PutObjectPolicyContext::default()
                            .with_default_canned_acl(Some(canned_acl))
                    } else {
                        crate::coordinator::PutObjectPolicyContext::default()
                            .with_acl_grant_headers(
                                req.header("x-amz-grant-read"),
                                req.header("x-amz-grant-write"),
                                req.header("x-amz-grant-read-acp"),
                                req.header("x-amz-grant-write-acp"),
                                req.header("x-amz-grant-full-control"),
                            )
                    },
                };
                self.coordinator
                    .validate_put_bucket_acl_request_on_admitted_route(
                        storage_route_admission,
                        &acl_req,
                    )?;
                validate_request_checksum_headers(req, true, true)?;
                self.coordinator
                    .put_bucket_acl_on_admitted_route(storage_route_admission, &acl_req)?;
                Ok(S3Response::put_bucket_acl())
            }
            LegacyOperation::CreateMultipartUpload { bucket, key } => {
                let sse_customer = parse_sse_customer_request(req)?;
                let sse_s3 =
                    parse_managed_encryption_request(req, sse_customer.is_some())?.is_some();
                let sse_customer_headers = sse_customer
                    .as_ref()
                    .map(SseCustomerRequest::response_headers);
                validate_write_request_header_section_size(req)
                    .map_err(WriteSizeError::diagnostic)?;
                let (metadata, system_metadata) = parse_request_metadata_without_checksum_headers(
                    req.raw_headers()
                        .iter()
                        .map(|(name, value)| (name.as_str(), value.as_bytes())),
                )?;

                // Parse optional checksum algorithm/type headers.
                let checksum_algorithm = match req.header("x-amz-checksum-algorithm") {
                    None => None,
                    Some(v) => Some(parse_checksum_algorithm_header_value(v)?),
                };
                let checksum_type = match req.header("x-amz-checksum-type") {
                    None => None,
                    Some(v) => Some(ChecksumType::parse(v).ok_or_else(|| {
                        ServerError::InvalidRequestHostId {
                            reason: "Value for x-amz-checksum-type header is invalid.".to_string(),
                        }
                    })?),
                };

                // Validate: checksum-type without checksum-algorithm is invalid.
                if checksum_type.is_some() && checksum_algorithm.is_none() {
                    return Err(ServerError::InvalidRequestHostId {
                        reason: "The x-amz-checksum-type header can only be used with the x-amz-checksum-algorithm header.".to_string(),
                    });
                }

                // Build validated config (rejects invalid algo+type combinations).
                let checksum = match checksum_algorithm {
                    Some(algo) => Some(MultipartChecksumConfig::new(algo, checksum_type).map_err(
                        |_| {
                            let Some(checksum_type) = checksum_type else {
                                return ServerError::InvalidRequestHostId {
                                    reason: "Invalid checksum configuration".to_string(),
                                };
                            };
                            ServerError::InvalidRequestHostId {
                                reason: format!(
                                    "The {} checksum type cannot be used with the {} checksum algorithm.",
                                    checksum_type.as_str(),
                                    algo.as_str().to_ascii_lowercase()
                                ),
                            }
                        },
                    )?),
                    None => None,
                };
                let inline_tags = if let Some(tagging_header) = req.header("x-amz-tagging") {
                    let tags = xml::parse_url_encoded_tags(tagging_header)
                        .map_err(xml::InlineTagError::into_legacy)?;
                    if tags.is_empty() {
                        None
                    } else {
                        Some(tags)
                    }
                } else {
                    None
                };
                let requester = self.requester_from_auth(auth, req)?;
                let acl = parse_put_object_write_acl(req)?;
                let object_lock = parse_object_lock_headers(req)?;
                let encryption = crate::coordinator::WriteEncryptionRequest::from_request_parts(
                    sse_customer.as_ref(),
                    sse_s3.then_some(storage::ManagedEncryptionAlgorithm::Aes256),
                )?;
                let policy_context = put_object_policy_context_from_request(
                    PutObjectGrantHeaders::first(req),
                    inline_tags.as_ref().map(xml::TagSet::as_aws_tag_set),
                    None,
                    req.header(WEBSITE_REDIRECT_LOCATION_HEADER_NAME),
                    acl.policy_condition_value(),
                    encryption,
                    PutObjectConditionalHeaders::legacy(req),
                )
                .with_object_creation_operation(false);

                let result = self.coordinator.create_multipart_upload_on_admitted_route(
                    storage_route_admission,
                    &crate::coordinator::CreateMultipartUploadRequest {
                        object: object_request(&bucket, &key, requester, expected_bucket_owner)?,
                        metadata: &metadata,
                        system_metadata: &system_metadata,
                        tags: inline_tags.as_ref().map(xml::TagSet::as_aws_tag_set),
                        checksum,
                        acl,
                        policy_context,
                        object_lock,
                        encryption,
                    },
                )?;
                Ok(S3Response::create_multipart_upload(
                    bucket.as_str(),
                    &key,
                    &result.upload_id,
                    crate::http::response::CreateMultipartUploadResponseContext {
                        managed_encryption: result.managed_encryption,
                        checksum_algorithm: checksum.map(MultipartChecksumConfig::algorithm),
                        checksum_type: checksum.map(MultipartChecksumConfig::checksum_type),
                        lifecycle_abort: result.lifecycle_abort.as_ref(),
                        sse_customer: sse_customer_headers.as_ref(),
                    },
                ))
            }
            LegacyOperation::UploadPart { bucket, key } => {
                let (upload_id_raw, part_number_raw) = request::parse_upload_part_query_raw(
                    req.query_string(),
                    ServerError::UploadPartCopyMissingUploadId,
                )?;
                let upload_id = parse_present_upload_id(upload_id_raw.as_str())?;
                // Normal UploadPart requests are intercepted in serve.rs and
                // streamed before they reach dispatch_routed(). Only copy-source
                // variants should remain on this buffered path.
                let Some(source) = router::CopySourceHeader::find(req) else {
                    return Err(ServerError::InternalError {
                        reason: "buffered dispatcher reached non-copy UploadPart".to_string(),
                    });
                };
                let copy_source = source.value();

                let requester = self.requester_from_auth(auth, req)?;
                let upload_request = multipart_object_request(
                    &bucket,
                    &key,
                    upload_id,
                    requester,
                    expected_bucket_owner,
                )?;
                self.coordinator
                    .validate_in_progress_multipart_upload_target_on_admitted_route(
                        storage_route_admission,
                        &upload_request,
                    )?;
                let part_number = request::parse_upload_part_copy_number_value(&part_number_raw)?;

                let (src_bucket, src_key, src_version_id) = parse_copy_source_header(copy_source)?;
                let source_sse_customer = parse_sse_customer_copy_source_request(req)?;
                let sse_customer = parse_sse_customer_request(req)?;
                validate_read_encryption_headers(req).map_err(ReadEncryptionError::into_source)?;
                let src_cond = copy_source_condition_from_headers(req);
                let copy_source_range =
                    if let Some(range_header) = req.header("x-amz-copy-source-range") {
                        Some(crate::range::parse_copy_source_range(range_header)?)
                    } else {
                        None
                    };
                let result = self
                    .coordinator
                    .upload_part_copy_on_admitted_route(
                        storage_route_admission,
                        &UploadPartCopyRequest {
                            source: CopySource::new(
                                src_bucket,
                                src_key,
                                src_version_id,
                                &src_cond,
                                expected_source_bucket_owner(req),
                            ),
                            upload: upload_request,
                            part_number,
                            copy_source_range,
                            policy_context: PutObjectPolicyContext::new(
                                Some(copy_source),
                                None,
                                None,
                            ),
                            source_sse_customer: source_sse_customer.as_ref(),
                            sse_customer: sse_customer.as_ref(),
                        },
                    )
                    .map_err(|err| match err {
                        ServerError::PreconditionFailed { condition } => {
                            ServerError::UploadPartCopyPreconditionFailed {
                                condition: condition.to_string(),
                            }
                        }
                        other => other,
                    })?;
                Ok(S3Response::upload_part_copy(&result))
            }
            LegacyOperation::CompleteMultipartUpload { bucket, key } => {
                validate_read_encryption_headers(req).map_err(ReadEncryptionError::into_source)?;
                let wire_ids = WireResponseIds::new(
                    current_trace_context().request_id(),
                    self.host_id.clone(),
                );
                // AWS rejects unsupported conditional-header combinations before
                // resolving the upload, but evaluates a supported condition only
                // after all multipart completion validation has succeeded.
                let cond = complete_multipart_write_condition_from_headers(req)?;
                let upload_id =
                    match parse_required_upload_id(req.query_param_lossy("uploadId").as_deref()) {
                        Ok(upload_id) => upload_id,
                        Err(ServerError::NoSuchUpload { upload_id }) => {
                            return Ok(S3Response::complete_multipart_no_such_upload(
                                &upload_id, &wire_ids,
                            ));
                        }
                        Err(err) => return Err(err),
                    };
                let upload_id_text = upload_id.as_str().to_string();
                let requester = self.requester_from_auth(auth, req)?;
                let upload_request = multipart_object_request(
                    &bucket,
                    &key,
                    upload_id,
                    requester,
                    expected_bucket_owner,
                )?;
                match self
                    .coordinator
                    .validate_complete_multipart_upload_target_on_admitted_route(
                        storage_route_admission,
                        &upload_request,
                    ) {
                    Ok(()) => {}
                    Err(ServerError::NoSuchUpload { upload_id }) => {
                        return Ok(S3Response::complete_multipart_no_such_upload(
                            &upload_id, &wire_ids,
                        ));
                    }
                    Err(err) => return Err(err),
                }
                // AWS validates the value shape of these headers after resolving
                // the upload but before parsing the completion XML.
                let claimed_checksum = extract_encoded_checksum_header(req)?;
                if let Some(claimed) = claimed_checksum.as_ref() {
                    claimed.validate_complete_multipart_header_value()?;
                }
                let expected_object_size = req
                    .header("x-amz-mp-object-size")
                    .map(|value| {
                        value.parse::<u64>().map_err(|_| {
                            ServerError::CompleteMultipartExpectedSizeHeaderInvalid {
                                value: value.to_string(),
                            }
                        })
                    })
                    .transpose()?;
                let parts = match xml::parse_complete_multipart_upload_xml(&req.body) {
                    Ok(parts) => parts,
                    Err(ServerError::MalformedXML { .. }) => {
                        return Ok(S3Response::complete_multipart_malformed_xml(&wire_ids));
                    }
                    Err(err) => return Err(err),
                };
                let sse_customer = parse_sse_customer_request(req)?;
                let result = match self
                    .coordinator
                    .complete_multipart_upload_on_admitted_route(
                        storage_route_admission,
                        &crate::coordinator::CompleteMultipartUploadRequest {
                            upload: upload_request,
                            parts: &parts,
                            claimed_checksum: claimed_checksum.as_ref(),
                            expected_object_size,
                            cond: &cond,
                            sse_customer: sse_customer.as_ref(),
                        },
                    ) {
                    Ok(result) => result,
                    Err(ServerError::NoSuchUpload { .. }) => {
                        return Ok(S3Response::complete_multipart_no_such_upload(
                            &upload_id_text,
                            &wire_ids,
                        ));
                    }
                    Err(ServerError::InvalidPart { part_number }) => {
                        let etag = parts
                            .iter()
                            .find(|part| part.part_number == part_number)
                            .map(|part| part.etag.as_str())
                            .unwrap_or("");
                        return Ok(S3Response::complete_multipart_invalid_part(
                            &upload_id_text,
                            part_number,
                            etag,
                            &wire_ids,
                        ));
                    }
                    Err(ServerError::InvalidPartOrder) => {
                        return Ok(S3Response::complete_multipart_invalid_part_order(
                            &upload_id_text,
                            &wire_ids,
                        ));
                    }
                    Err(ServerError::EntityTooSmall {
                        part_number,
                        size,
                        min,
                    }) => {
                        let etag = parts
                            .iter()
                            .find(|part| part.part_number == part_number)
                            .map(|part| part.etag.as_str())
                            .unwrap_or("");
                        return Ok(S3Response::complete_multipart_entity_too_small(
                            size,
                            min,
                            part_number,
                            etag,
                            &wire_ids,
                        ));
                    }
                    Err(err) => return Err(err),
                };
                Ok(S3Response::complete_multipart_upload(
                    bucket.as_str(),
                    &key,
                    self.coordinator.region(),
                    &result,
                ))
            }
            LegacyOperation::AbortMultipartUpload { bucket, key } => {
                let upload_id =
                    parse_required_upload_id(req.query_param_lossy("uploadId").as_deref())?;
                let requester = self.requester_from_auth(auth, req)?;
                self.coordinator.abort_multipart_upload_on_admitted_route(
                    storage_route_admission,
                    &multipart_object_request(
                        &bucket,
                        &key,
                        upload_id,
                        requester,
                        expected_bucket_owner,
                    )?,
                )?;
                Ok(S3Response::abort_multipart_upload())
            }
            LegacyOperation::ListMultipartUploads { bucket } => {
                let prefix = req.query_param_lossy("prefix");
                let delimiter = req.query_param_lossy("delimiter");
                let key_marker = req.query_param_lossy("key-marker");
                let upload_id_marker = req.query_param_lossy("upload-id-marker");
                let encoding_type = req.query_param_lossy("encoding-type");
                let max_uploads =
                    parse_s3_list_limit(req.query_param_lossy("max-uploads"), "max-uploads")?;
                validate_list_encoding_type(encoding_type.as_deref())?;
                let effective_upload_id_marker = key_marker
                    .as_deref()
                    .filter(|marker| !marker.is_empty())
                    .and(upload_id_marker.as_deref())
                    .filter(|marker| !marker.is_empty());
                let parsed_upload_id_marker =
                    parse_optional_upload_id_marker(effective_upload_id_marker)?;
                let requester = self.requester_from_auth(auth, req)?;
                let result = self.coordinator.list_multipart_uploads_on_admitted_route(
                    storage_route_admission,
                    &crate::coordinator::ListMultipartUploadsRequest {
                        bucket: bucket_request(&bucket, requester, expected_bucket_owner)?,
                        prefix: prefix.as_deref(),
                        delimiter: delimiter.as_deref(),
                        key_marker: key_marker.as_deref(),
                        upload_id_marker: parsed_upload_id_marker,
                        max_uploads,
                    },
                )?;
                let rendered = self.render_multipart_uploads(result)?;
                Ok(S3Response::list_multipart_uploads(
                    xml::RenderedListMultipartUploadsRequest {
                        bucket: bucket.as_str(),
                        prefix: prefix.as_deref(),
                        delimiter: delimiter.as_deref(),
                        key_marker: key_marker.as_deref(),
                        upload_id_marker: effective_upload_id_marker,
                        encoding_type: encoding_type.as_deref(),
                        max_uploads,
                    },
                    &rendered,
                ))
            }
            LegacyOperation::ListParts { bucket, key } => {
                let max_parts =
                    parse_s3_list_limit(req.query_param_lossy("max-parts"), "max-parts")?;
                let part_number_marker = parse_optional_s3_list_integer(
                    req.query_param_lossy("part-number-marker"),
                    "part-number-marker",
                )?;
                let upload_id =
                    parse_required_upload_id(req.query_param_lossy("uploadId").as_deref())?;
                let requester = self.requester_from_auth(auth, req)?;
                let result = self.coordinator.list_parts_on_admitted_route(
                    storage_route_admission,
                    &crate::coordinator::ListPartsRequest {
                        upload: multipart_object_request(
                            &bucket,
                            &key,
                            upload_id.clone(),
                            requester,
                            expected_bucket_owner,
                        )?,
                        part_number_marker,
                        max_parts,
                    },
                )?;
                let owner = xml::RenderedCanonicalUser {
                    canonical_id: result.owner.canonical_id.clone(),
                    display_name: None,
                };
                let initiator = xml::RenderedCanonicalUser {
                    canonical_id: result.initiator.canonical_id.clone(),
                    display_name: self
                        .find_account_by_canonical_user_id(&result.initiator.canonical_id)?
                        .map(|account| account.display_name().to_string()),
                };
                Ok(S3Response::list_parts(
                    bucket.as_str(),
                    &key,
                    upload_id.as_str(),
                    part_number_marker,
                    max_parts,
                    &initiator,
                    &owner,
                    &result,
                ))
            }
            // OptionsRequest is handled before auth in handle_s3_request
            LegacyOperation::OptionsRequest { .. } => {
                unreachable!("OPTIONS handled before dispatch")
            }
            LegacyOperation::ListObjectVersions { bucket } => {
                let prefix = req.query_param_lossy("prefix");
                let delimiter = req.query_param_lossy("delimiter").filter(|d| !d.is_empty());
                let key_marker = req.query_param_lossy("key-marker");
                let encoding_type = req.query_param_lossy("encoding-type");
                let version_id_marker =
                    request::parse_optional_version_id(req.query_param_lossy("version-id-marker"))?;
                if version_id_marker.is_some() && key_marker.is_none() {
                    return Err(ServerError::InvalidArgument {
                        reason: "A version-id marker cannot be specified without a key marker."
                            .to_string(),
                    });
                }
                let max_keys_param = req.query_param_lossy("max-keys");
                let requested_max_keys = parse_requested_max_keys(max_keys_param.as_deref())?;
                let policy_requested_max_keys = max_keys_param
                    .as_deref()
                    .map(|value| parse_requested_max_keys(Some(value)))
                    .transpose()?;
                let requester = self.requester_from_auth(auth, req)?;

                let result = self.coordinator.list_object_versions_on_admitted_route(
                    storage_route_admission,
                    &crate::coordinator::ListObjectVersionsRequest {
                        bucket: bucket_request(&bucket, requester, expected_bucket_owner)?,
                        prefix: prefix.as_deref(),
                        delimiter: delimiter.as_deref(),
                        key_marker: key_marker.as_deref(),
                        version_id_marker,
                        max_keys: requested_max_keys,
                        requested_max_keys: policy_requested_max_keys,
                    },
                )?;
                Ok(S3Response::list_object_versions(
                    bucket.as_str(),
                    prefix.as_deref(),
                    delimiter.as_deref(),
                    key_marker.as_deref(),
                    encoding_type.as_deref(),
                    requested_max_keys,
                    &result,
                ))
            }
        }
    }

    fn unsupported_sigv2_error(authorization: Option<&str>, region: &str) -> Option<ServerError> {
        if authorization.is_some_and(|value| value.starts_with("AWS ")) && requires_sigv4(region) {
            return Some(ServerError::InvalidRequest {
                reason: "The authorization mechanism you have provided is not supported. Please use AWS4-HMAC-SHA256.".to_string(),
            });
        }
        None
    }

    #[cfg(test)]
    fn authenticate(
        &self,
        req: &S3Request,
        bucket: Option<&str>,
    ) -> Result<AuthContext, ServerError> {
        self.authenticate_with_payload_check(req, true, bucket)
    }

    fn authenticate_for_service(
        &self,
        req: &S3Request,
        bucket: Option<&str>,
        service: ServiceKind,
    ) -> Result<AuthContext, ServerError> {
        if service == ServiceKind::S3Control {
            Self::require_content_sha256_for_sigv4_header_auth(req)?;
        }
        let canonical_path = service.canonical_signing_path(req.path());
        self.authenticate_with_payload_check_for_service(
            req,
            true,
            bucket,
            service.signing_service(),
            &canonical_path,
        )
    }

    /// Authenticate a request, optionally skipping x-amz-content-sha256 body
    /// verification.
    ///
    /// Streaming write setup passes `verify_payload_hash = false` because the
    /// body is consumed incrementally in `serve.rs`. Buffered request handling
    /// must pass `true`.
    fn authenticate_with_payload_check(
        &self,
        req: &S3Request,
        verify_payload_hash: bool,
        bucket: Option<&str>,
    ) -> Result<AuthContext, ServerError> {
        self.authenticate_with_payload_check_for_service(
            req,
            verify_payload_hash,
            bucket,
            auth::SigningService::S3,
            req.path(),
        )
    }

    fn authenticate_object_with_cors(
        &self,
        req: &S3Request,
        bucket: &BucketName,
        verify_payload_hash: bool,
    ) -> crate::coordinator::BucketCorsResult<AuthContext, ServerError> {
        self.authenticate_object_with_cors_raw(req, bucket.as_str(), verify_payload_hash)
    }

    fn authenticate_bucket_with_cors(
        &self,
        req: &S3Request,
        bucket: &BucketName,
    ) -> crate::coordinator::BucketCorsResult<AuthContext, ServerError> {
        self.authenticate_with_region_presence(
            req,
            true,
            RegionHintScope::Bucket(Some(bucket.as_str())),
            auth::SigningService::S3,
            req.path(),
            |bucket| {
                let Ok(admission) = self.coordinator.admit_storage_route_for_request() else {
                    return crate::coordinator::BucketCorsResult::before_acquisition(Ok(false));
                };
                #[cfg(test)]
                contracts::testing::before_region_bucket_observation(self);
                self.coordinator
                    .bucket_region_presence_with_cors_on_admitted_route(&admission, bucket)
            },
        )
    }

    fn authenticate_object_with_cors_raw(
        &self,
        req: &S3Request,
        bucket: &str,
        verify_payload_hash: bool,
    ) -> crate::coordinator::BucketCorsResult<AuthContext, ServerError> {
        self.authenticate_with_region_presence(
            req,
            verify_payload_hash,
            RegionHintScope::Object(bucket),
            auth::SigningService::S3,
            req.path(),
            |bucket| {
                let Ok(admission) = self.coordinator.admit_storage_route_for_request() else {
                    return crate::coordinator::BucketCorsResult::before_acquisition(Ok(false));
                };
                #[cfg(test)]
                contracts::testing::before_region_bucket_observation(self);
                self.coordinator
                    .bucket_region_presence_with_cors_on_admitted_route(&admission, bucket)
            },
        )
    }

    fn authenticate_object_without_cors_raw(
        &self,
        req: &S3Request,
        bucket: &str,
        verify_payload_hash: bool,
    ) -> Result<AuthContext, ServerError> {
        self.authenticate_with_region_presence(
            req,
            verify_payload_hash,
            RegionHintScope::Object(bucket),
            auth::SigningService::S3,
            req.path(),
            |bucket| self.region_presence_without_cors(bucket),
        )
        .into_result()
    }

    fn authenticate_object_with_payload_check(
        &self,
        req: &S3Request,
        verify_payload_hash: bool,
        bucket: &BucketName,
    ) -> Result<AuthContext, ServerError> {
        self.authenticate_with_region_presence(
            req,
            verify_payload_hash,
            RegionHintScope::Object(bucket.as_str()),
            auth::SigningService::S3,
            req.path(),
            |bucket| self.region_presence_without_cors(bucket),
        )
        .into_result()
    }

    fn region_presence_without_cors(
        &self,
        bucket: &BucketName,
    ) -> crate::coordinator::BucketCorsResult<bool, ServerError> {
        let exists = self
            .coordinator
            .admit_storage_route_for_request()
            .ok()
            .is_some_and(|admission| {
                self.coordinator
                    .bucket_exists_on_admitted_route(&admission, bucket)
                    .unwrap_or(false)
            });
        crate::coordinator::BucketCorsResult::before_acquisition(Ok(exists))
    }

    fn authenticate_with_payload_check_for_service(
        &self,
        req: &S3Request,
        verify_payload_hash: bool,
        bucket: Option<&str>,
        expected_service: auth::SigningService,
        canonical_path: &str,
    ) -> Result<AuthContext, ServerError> {
        self.authenticate_with_region_presence(
            req,
            verify_payload_hash,
            RegionHintScope::Bucket(bucket),
            expected_service,
            canonical_path,
            |bucket| self.region_presence_without_cors(bucket),
        )
        .into_result()
    }

    fn authenticate_with_region_presence(
        &self,
        req: &S3Request,
        verify_payload_hash: bool,
        scope: RegionHintScope<'_>,
        expected_service: auth::SigningService,
        canonical_path: &str,
        region_presence: impl FnOnce(
            &BucketName,
        ) -> crate::coordinator::BucketCorsResult<bool, ServerError>,
    ) -> crate::coordinator::BucketCorsResult<AuthContext, ServerError> {
        let before = crate::coordinator::BucketCorsResult::before_acquisition;
        let now = match current_auth_epoch_secs() {
            Ok(now) => now,
            Err(error) => return before(Err(error)),
        };

        let auth_result = authenticate_request(
            req.method.as_str(),
            canonical_path,
            req.query_string(),
            &req.header_source(),
            &req.body,
            &self.identity_provider,
            auth::ExpectedSigningRegion::ExactEndpointRegion(self.coordinator.region()),
            expected_service,
            now,
        );

        let auth = match auth_result {
            Ok(auth) => auth,
            Err(auth::AuthError::MissingAuth) => AuthContext::anonymous(),
            // Missing x-amz-date when declared as signed → AccessDenied
            // AWS: "AWS authentication requires a valid Date or x-amz-date header"
            Err(auth::AuthError::MissingSignedHeader { header }) if header == "x-amz-date" => {
                return before(Err(ServerError::Auth(auth::AuthError::AccessDenied)));
            }
            Err(auth::AuthError::UnsupportedAuthType) => {
                if let Some(err) = Self::unsupported_sigv2_error(
                    req.header("authorization"),
                    self.coordinator.region(),
                ) {
                    return before(Err(err));
                }
                return before(Err(ServerError::Auth(auth::AuthError::UnsupportedAuthType)));
            }
            Err(auth::AuthError::InvalidHeaderCredentialRegion {
                provided_region,
                expected_region,
            }) => {
                let bucket = match scope {
                    RegionHintScope::Bucket(bucket) => bucket.map(|name| (name, true)),
                    RegionHintScope::Object(bucket) => Some((bucket, false)),
                    RegionHintScope::None => None,
                };
                let (presence, name_has_region_hint) = if let Some((bucket, allow_name_hint)) =
                    bucket
                {
                    let bucket = match parse_bucket_name(bucket) {
                        Ok(bucket) => bucket,
                        Err(error) => return before(Err(error)),
                    };
                    (
                        region_presence(&bucket),
                        allow_name_hint && self.account_regional_bucket_region_is_known(&bucket),
                    )
                } else {
                    (
                        crate::coordinator::BucketCorsResult::before_acquisition(Ok(false)),
                        false,
                    )
                };
                return presence.map_outcome(|observation| {
                    let bucket_region_header = observation.unwrap_or(false) || name_has_region_hint;
                    Err(ServerError::WrongRegion {
                        provided_region,
                        expected_region,
                        bucket_region_header,
                    })
                });
            }
            Err(err) => return before(Err(Self::map_auth_error(err))),
        };

        // Verify payload integrity: if the client provided an actual content hash
        // (not UNSIGNED-PAYLOAD and not STREAMING-*), recompute and compare to
        // detect transit corruption. STREAMING-* bodies are verified by the
        // chunked decoder.
        if verify_payload_hash {
            if let Some(claimed) = req.header("x-amz-content-sha256") {
                if claimed != "UNSIGNED-PAYLOAD" && !claimed.starts_with("STREAMING-") {
                    let actual = auth::canonical::sha256_hex(&req.body);
                    if actual != claimed {
                        return before(Err(ServerError::XAmzContentSHA256Mismatch {
                            client_hash: claimed.to_string(),
                            server_hash: actual,
                        }));
                    }
                }
            }
        }

        before(Ok(auth))
    }

    fn require_content_sha256_for_sigv4_header_auth(req: &S3Request) -> Result<(), ServerError> {
        if req.header("x-amz-content-sha256").is_some() {
            return Ok(());
        }
        if req.header_count("authorization") == 1
            && req
                .header("authorization")
                .is_some_and(|value| value.starts_with("AWS4-HMAC-SHA256"))
        {
            return Err(ServerError::InvalidRequest {
                reason: "Missing required header for this request: x-amz-content-sha256"
                    .to_string(),
            });
        }
        Ok(())
    }

    fn enforce_bucket_region(
        &self,
        storage_route_admission: &storage::StorageClusterRouteAdmission,
        bucket: &BucketName,
        auth: &AuthContext,
    ) -> Result<(), ServerError> {
        let Some(signing_region) = auth.signing_region.as_deref() else {
            return Ok(());
        };
        if signing_region == self.coordinator.region() {
            return Ok(());
        }
        match auth.mode {
            AuthMode::HeaderSigV4 => Err(ServerError::WrongRegion {
                provided_region: signing_region.to_string(),
                expected_region: self.coordinator.region().to_string(),
                bucket_region_header: self
                    .coordinator
                    .bucket_exists_on_admitted_route(storage_route_admission, bucket)?,
            }),
            AuthMode::PresignedSigV4 => Err(ServerError::Auth(
                auth::AuthError::InvalidQueryCredentialRegion {
                    param: "X-Amz-Credential",
                    provided_region: signing_region.to_string(),
                    expected_region: self.coordinator.region().to_string(),
                },
            )),
            AuthMode::PostSigV4 => {
                // POST form credentials are authenticated with
                // ExactEndpointRegion before AuthContext is built. Reaching
                // this deferred bucket-region check would mean a future
                // refactor bypassed the AWS-shaped POST scope validation.
                debug_assert_eq!(
                    signing_region,
                    self.coordinator.region(),
                    "POST SigV4 region mismatch must be rejected during form credential validation"
                );
                Err(ServerError::InternalError {
                    reason:
                        "POST SigV4 reached deferred bucket-region check after credential validation"
                            .to_string(),
                })
            }
            AuthMode::Anonymous => Ok(()),
        }
    }

    fn enforce_bucket_region_with_cors(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        bucket: &BucketName,
        auth: &AuthContext,
    ) -> crate::coordinator::BucketCorsResult<(), ServerError> {
        if auth.mode == AuthMode::HeaderSigV4
            && auth
                .signing_region
                .as_deref()
                .is_some_and(|region| region != self.coordinator.region())
        {
            return self
                .coordinator
                .bucket_region_presence_with_cors_on_admitted_route(admission, bucket)
                .map_outcome(|observation| {
                    Err(ServerError::WrongRegion {
                        provided_region: auth.signing_region.clone().unwrap_or_default(),
                        expected_region: self.coordinator.region().to_string(),
                        bucket_region_header: observation.unwrap_or(false),
                    })
                });
        }
        crate::coordinator::BucketCorsResult::before_acquisition(
            self.enforce_bucket_region(admission, bucket, auth),
        )
    }

    fn enforce_bucket_region_raw(
        &self,
        storage_route_admission: &storage::StorageClusterRouteAdmission,
        bucket: &str,
        auth: &AuthContext,
    ) -> Result<(), ServerError> {
        let bucket = parse_bucket_name(bucket)?;
        self.enforce_bucket_region(storage_route_admission, &bucket, auth)
    }

    /// Reject streaming requests that fell through `route_streaming`.
    ///
    /// Valid streaming requests are handled by the streaming path in serve.rs.
    /// If a request with `x-amz-content-sha256: STREAMING-*` reaches the
    /// non-streaming path, it means preconditions were missing (content-encoding,
    /// decoded-content-length, etc.). Reject rather than processing raw wire data.
    fn reject_streaming_fallthrough(&self, req: &S3Request) -> Result<(), ServerError> {
        let content_sha = match req.header("x-amz-content-sha256") {
            Some(v) if v.starts_with("STREAMING-") => v,
            _ => return Ok(()),
        };

        // Whitelist allowed streaming tokens — reject unknown ones.
        match content_sha {
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
            | "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
            | "STREAMING-UNSIGNED-PAYLOAD-TRAILER" => {}
            _ => {
                return Err(ServerError::UnsupportedStreamingToken {
                    token: content_sha.to_string(),
                });
            }
        }

        // Require x-amz-decoded-content-length.
        let expected_str = req
            .header("x-amz-decoded-content-length")
            .ok_or(ServerError::MissingContentLength)?;
        expected_str
            .parse::<usize>()
            .map_err(|_| ServerError::InvalidRequest {
                reason: format!("invalid x-amz-decoded-content-length: {expected_str}"),
            })?;

        // If all preconditions are met, the request should have gone through the
        // streaming path. If it didn't (e.g. non-PUT operation), reject it.
        Err(ServerError::InvalidRequest {
            reason: "streaming upload not supported for this operation".to_string(),
        })
    }

    /// Exercise the production aws-chunked parser and incremental decoder with
    /// a request whose complete wire body is already in memory.
    #[cfg(test)]
    fn maybe_decode_chunked(
        &self,
        req: &S3Request,
        auth: &AuthContext,
    ) -> Result<Option<S3Request>, ServerError> {
        let chunked = serve::parse_chunked_mode(req).map_err(ServerError::from)?;
        let mut decoder = match serve::make_chunked_decoder(&chunked, auth.streaming.as_ref())? {
            Some(decoder) => decoder,
            None => return Ok(None),
        };
        let data = decoder.feed(&req.body)?;
        if !decoder.is_done() {
            return Err(ServerError::IncompleteBody);
        }
        let trailers = decoder.into_trailers();
        serve::validate_chunked_post_decode(
            &chunked,
            u64::try_from(data.len()).expect("decoded test body length fits in u64"),
            &trailers,
            req.header("x-amz-trailer"),
        )?;
        Ok(Some(req.with_decoded_body(data, trailers)))
    }

    // ── Streaming write helpers ─────────────────────────────────────

    /// Prepare a streaming `PostObject` session after multipart field parsing.
    ///
    /// `form_fields` are non-file multipart fields parsed in order.
    #[cfg(test)]
    fn prepare_streaming_post_object(
        &self,
        req: &S3Request,
        bucket: &str,
        form_fields: &[(String, String)],
        file_name: Option<&str>,
    ) -> Result<StreamingPostContext, ServerError> {
        self.prepare_streaming_post_object_with_cors(req, bucket, form_fields, file_name)
            .into_result()
    }

    fn prepare_streaming_post_object_with_cors(
        &self,
        req: &S3Request,
        bucket: &str,
        form_fields: &[(String, String)],
        file_name: Option<&str>,
    ) -> crate::coordinator::BucketCorsResult<StreamingPostContext, ServerError> {
        let prepared: Result<
            crate::coordinator::BucketCorsResult<StreamingPostContext, ServerError>,
            ServerError,
        > = (|| {
            observability::trace_scope!(
                TRACE_TARGET,
                "HttpFrontend::prepare_streaming_post_object",
                "bucket={:?} file_name_present={}",
                bucket,
                file_name.is_some()
            );
            if req.header_count("authorization") == 1
                && req
                    .header("authorization")
                    .is_some_and(|value| value.starts_with("AWS4-HMAC-SHA256"))
            {
                Self::require_content_sha256_for_sigv4_header_auth(req)?;
                return Err(ServerError::PostObjectHeaderAuthUnsupported);
            }
            // AWS routes POST Object away from form authentication when this HTTP
            // header is present, regardless of its value. The header is therefore
            // neither decoded nor considered as a fallback form token.
            if req.header_count("x-amz-security-token") != 0 {
                return Err(ServerError::PostObjectNoAccessKeyPresented);
            }
            let header_auth = self.authenticate_with_payload_check(req, false, Some(bucket))?;

            let field = |name: &str| -> Option<&str> {
                form_fields
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(name))
                    .map(|(_, v)| v.as_str())
            };
            let now = current_auth_epoch_secs()?;
            let security_tokens = form_fields
                .iter()
                .filter(|(name, _)| name.eq_ignore_ascii_case("x-amz-security-token"))
                .map(|(_, value)| value.as_str())
                .collect::<Vec<_>>();

            let post_auth = if [
                "x-amz-algorithm",
                "x-amz-credential",
                "x-amz-date",
                "policy",
                "x-amz-signature",
            ]
            .iter()
            .any(|name| field(name).is_some())
            {
                let algo = field("x-amz-algorithm").ok_or_else(|| ServerError::InvalidRequest {
                    reason: "missing x-amz-algorithm".to_string(),
                })?;
                auth::authenticate_post_sigv4(
                    auth::PostSigV4Request {
                        algorithm: algo,
                        credential: field("x-amz-credential").ok_or_else(|| {
                            ServerError::InvalidRequest {
                                reason: "missing x-amz-credential".to_string(),
                            }
                        })?,
                        date: field("x-amz-date").ok_or_else(|| ServerError::InvalidRequest {
                            reason: "missing x-amz-date".to_string(),
                        })?,
                        policy_b64: field("policy").ok_or_else(|| ServerError::InvalidRequest {
                            reason: "missing policy".to_string(),
                        })?,
                        signature_hex: field("x-amz-signature").ok_or_else(|| {
                            ServerError::InvalidRequest {
                                reason: "missing x-amz-signature".to_string(),
                            }
                        })?,
                        security_tokens: &security_tokens,
                    },
                    &self.identity_provider,
                    auth::ExpectedCredentialScope::new(
                        auth::ExpectedSigningRegion::ExactEndpointRegion(self.coordinator.region()),
                        "s3",
                    ),
                    now,
                )
                .map_err(Self::map_auth_error)?
            } else {
                AuthContext::anonymous()
            };

            // Resolve object key (with ${filename} substitution).
            let pseudo_form = multipart::PostFormData {
                fields: form_fields.to_vec(),
                file_data: Vec::new(),
                file_name: file_name.map(std::string::ToString::to_string),
            };
            let key = pseudo_form.resolve_key()?;

            // Prefer explicit POST auth when present; otherwise fall back to header
            // auth, which may be anonymous for public-write buckets.
            let effective_auth = if post_auth.mode == AuthMode::Anonymous {
                &header_auth
            } else {
                &post_auth
            };
            let storage_route_admission = self.coordinator.admit_storage_route_for_request()?;
            self.enforce_bucket_region_raw(&storage_route_admission, bucket, effective_auth)?;

            let post_policy = if let Some(policy_b64) = field("policy") {
                let mut field_pairs: Vec<(&str, &str)> = form_fields
                    .iter()
                    .filter(|(k, _)| !k.eq_ignore_ascii_case("key"))
                    .map(|(k, v)| (k.as_str(), v.as_str()))
                    .collect();
                field_pairs.push(("key", key.as_str()));
                Some(
                    auth::prepare_post_policy(policy_b64, &field_pairs, bucket, now)
                        .map_err(Self::map_post_policy_error)?,
                )
            } else {
                None
            };

            // Build metadata headers from form fields.
            let mut header_pairs: Vec<(String, String)> = Vec::new();
            if let Some(ct) = field("Content-Type") {
                header_pairs.push(("content-type".to_string(), ct.to_string()));
            }
            // Pass through x-amz-meta-* fields.
            for (k, v) in form_fields {
                if k.to_ascii_lowercase().starts_with("x-amz-meta-") {
                    header_pairs.push((k.to_ascii_lowercase(), v.clone()));
                }
            }
            // Also pass cache-control, content-disposition, etc.
            for name in &[
                "cache-control",
                "content-disposition",
                "content-encoding",
                "content-language",
                "expires",
                WEBSITE_REDIRECT_LOCATION_HEADER_NAME,
            ] {
                if let Some(val) = field(name) {
                    header_pairs.push((name.to_string(), val.to_string()));
                }
            }
            let hp_refs: Vec<(&str, &str)> = header_pairs
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            let (metadata_blob, system_metadata) = parse_request_metadata(hp_refs.iter().copied())?;
            let tags = if let Some(tagging_field) = field("tagging") {
                let tags = xml::TagSet::parse_object_tagging_xml(tagging_field.as_bytes())?;
                if tags.is_empty() {
                    None
                } else {
                    Some(tags)
                }
            } else {
                None
            };
            let sse_customer_request =
                parse_sse_customer_form_fields(req.transport_security, form_fields)?;
            let managed_encryption =
                parse_managed_encryption_form_fields(form_fields, sse_customer_request.is_some())?;
            let cond = write_condition_from_headers(req)?;

            let requester = self.requester_from_auth(effective_auth, req)?;
            let acl = parse_put_object_acl(field("acl"));
            let request_encryption =
                crate::coordinator::WriteEncryptionRequest::from_request_parts(
                    sse_customer_request.as_ref(),
                    managed_encryption,
                )?;
            let bucket_name = parse_bucket_name(bucket)?;
            let stream_cleanup = self.coordinator.retained_stream_upload_cleanup(
                &storage_route_admission,
                &bucket_name,
                &key,
            )?;
            let write_request = AuthorizePutObjectRequest {
                object: ObjectRequest::new(
                    bucket_name.clone(),
                    key.clone(),
                    requester.clone(),
                    None,
                ),
                acl: acl.into(),
                policy_context: crate::coordinator::PutObjectPolicyContext::new(
                    None,
                    None,
                    acl.policy_condition_value(),
                )
                .with_if_match(req.header("if-match"))
                .with_if_none_match(cond.if_none_match_policy_value())
                .with_managed_encryption(managed_encryption)
                .with_sse_customer_algorithm(
                    sse_customer_request.as_ref().map(|req| req.algorithm()),
                )
                .with_website_redirect_location(field(WEBSITE_REDIRECT_LOCATION_HEADER_NAME))
                .with_request_object_tags(tags.as_ref().map(xml::TagSet::as_aws_tag_set)),
                object_lock: Ok(crate::coordinator::WriteObjectLock::Other(
                    ObjectLockState::default(),
                )),
                tags: tags.as_ref().map(xml::TagSet::as_aws_tag_set),
                encryption: request_encryption,
            };
            let begin_result = if req.header("origin").is_some() {
                self.coordinator
                    .begin_stream_put_with_cors_on_admitted_route(
                        &storage_route_admission,
                        &write_request,
                        storage_route_admission.authority_valid_until_ms(),
                    )
            } else {
                crate::coordinator::BucketCorsResult::before_acquisition(
                    self.coordinator
                        .begin_stream_put_with_storage_admission_and_cleanup_deadline(
                            &storage_route_admission,
                            &write_request,
                            storage_route_admission.authority_valid_until_ms(),
                        ),
                )
            };

            let success_status = field("success_action_status")
                .and_then(|s| s.parse::<u16>().ok())
                .unwrap_or(204);
            let success_redirect = field("success_action_redirect")
                .or_else(|| field("redirect"))
                .filter(|s| !s.is_empty())
                .map(std::string::ToString::to_string);
            let response_location = req.header("host").map(|host| {
                let scheme = if req.transport_security.is_secure() {
                    "https"
                } else {
                    "http"
                };
                format!(
                    "{scheme}://{host}/{}/{}",
                    percent_encode_location_path_segment(bucket_name.as_str()),
                    percent_encode_location_key(key.as_str())
                )
            });

            Ok(begin_result.and_then(|prepared_put| {
                Ok(StreamingPostContext {
                    trace: current_trace_context(),
                    storage_route_admission,
                    stream_cleanup,
                    session_id: prepared_put.session_id,
                    metadata_blob,
                    system_metadata,
                    success_status,
                    success_redirect,
                    response_location,
                    post_policy,
                    checksum: post_checksum_claim_from_fields(form_fields)?,
                    sse_customer: sse_customer_request,
                    authorized_write: prepared_put.authorized_write,
                })
            }))
        })();
        prepared.unwrap_or_else(|error| {
            crate::coordinator::BucketCorsResult::before_acquisition(Err(error))
        })
    }

    /// Finalize a streaming `PostObject` session and return a POST response.
    fn finalize_streaming_post_object(
        &self,
        ctx: &StreamingPostContext,
        crc64: u64,
        total_size: u64,
        actual_checksum: Option<&RawChecksum>,
    ) -> Result<S3Response, ServerError> {
        let _trace = observability::AttachedTrace::new(ctx.trace.clone());
        observability::trace_scope!(
            TRACE_TARGET,
            "HttpFrontend::finalize_streaming_post_object",
            "bucket={:?} key={:?} bytes={}",
            ctx.bucket(),
            ctx.key(),
            total_size
        );
        // Validate late size-dependent policy constraints.
        if let Some(post_policy) = ctx.post_policy.as_ref() {
            let file_size =
                usize::try_from(total_size).map_err(|_| ServerError::ObjectTooLarge {
                    size: total_size,
                    max: crate::coordinator::MAX_OBJECT_SIZE,
                })?;

            auth::validate_prepared_post_policy_size(post_policy, file_size)
                .map_err(Self::map_post_policy_error)?;
        }

        if let Some(claimed) = ctx.checksum.as_ref() {
            let Some(actual) = actual_checksum else {
                return Err(ServerError::InvalidRequest {
                    reason: "checksum algorithm was not computed".to_string(),
                });
            };
            if actual.algorithm() != claimed.algorithm()
                || actual.bytes() != claimed.expected_bytes()
            {
                return Err(ServerError::ChecksumDigestMismatch {
                    algorithm: claimed.algorithm().as_str().to_string(),
                });
            }
        }

        let result = self
            .coordinator
            .finalize_authorized_stream_put_with_storage_admission(
                &ctx.storage_route_admission,
                &crate::coordinator::AuthorizedFinalizeStreamPutRequest {
                    session_id: ctx.session_id(),
                    crc64,
                    total_size,
                    metadata_blob: &ctx.metadata_blob,
                    system_metadata: &ctx.system_metadata,
                    cond: &crate::conditional::WriteCondition::default(),
                },
                &ctx.authorized_write,
            )?;

        let mut resp = S3Response::post_object(
            &result,
            ctx.bucket().as_str(),
            ctx.key().as_str(),
            ctx.success_status,
            ctx.success_redirect.as_deref(),
            ctx.response_location.as_deref(),
        );
        apply_sse_customer_write_response_headers(&mut resp, ctx.sse_customer.as_ref());
        Ok(resp)
    }

    fn map_post_policy_error(error: auth::PostPolicyError) -> ServerError {
        match error {
            auth::PostPolicyError::InvalidDocument(reason) => {
                ServerError::InvalidPolicyDocument { reason }
            }
            auth::PostPolicyError::Malformed(_) => ServerError::InvalidRequest {
                reason: error.to_string(),
            },
            auth::PostPolicyError::ConditionFailed {
                condition: "content-length-range",
                ..
            } => ServerError::InvalidRequest {
                reason: error.to_string(),
            },
            auth::PostPolicyError::ConditionFailed {
                field: Some(field), ..
            } => ServerError::PostPolicyAccessDenied {
                reason: format!("Access denied by POST policy condition on field '{field}'"),
            },
            auth::PostPolicyError::ConditionExpressionFailed { expression } => {
                ServerError::PostPolicyConditionAccessDenied { expression }
            }
            auth::PostPolicyError::Expired | auth::PostPolicyError::ConditionFailed { .. } => {
                ServerError::Auth(auth::AuthError::AccessDenied)
            }
        }
    }

    /// Append a segment to a streaming POST session.
    fn streaming_append_post_segment(
        &self,
        ctx: &StreamingPostContext,
        segment_index: u32,
        data: &[u8],
    ) -> Result<(), ServerError> {
        let _trace = observability::AttachedTrace::new(ctx.trace.clone());
        observability::trace_scope!(
            TRACE_TARGET,
            "HttpFrontend::streaming_append_post_segment",
            "bucket={:?} key={:?} segment_index={} bytes={}",
            ctx.bucket(),
            ctx.key(),
            segment_index,
            data.len()
        );
        self.coordinator
            .append_stream_put_data_with_storage_admission(
                &ctx.storage_route_admission,
                &crate::coordinator::AppendStreamPutRequest {
                    bucket: ctx.authorized_write.bucket_typed(),
                    key: ctx.authorized_write.key_typed(),
                    session_id: ctx.session_id(),
                    segment_index,
                    data,
                    sse_customer: ctx.sse_customer.as_ref(),
                },
            )
    }

    /// Abort a streaming POST session (best-effort cleanup).
    fn abort_streaming_post_object(&self, ctx: &StreamingPostContext) {
        let _trace = observability::AttachedTrace::new(ctx.trace.clone());
        observability::trace_scope!(
            TRACE_TARGET,
            "HttpFrontend::abort_streaming_post_object",
            "bucket={:?} key={:?}",
            ctx.bucket(),
            ctx.key()
        );
        let _ = self
            .coordinator
            .abort_stream_upload_with_retained_cleanup(&ctx.stream_cleanup, ctx.session_id());
    }

    /// Rebuild the wire head so test fixtures pass through listener selection
    /// and parsing before preparation. Streaming bodies arrive separately.
    #[cfg(test)]
    fn streaming_route_for_test(
        &self,
        req: S3Request,
    ) -> Result<router::StreamingRoute, ServerError> {
        let (mut parts, ()) = http::Request::new(()).into_parts();
        parts.method = req.method.clone();
        parts.uri = req.uri.clone();
        let transport_security = req.transport_security;
        let tls_version = req.tls_version;
        let source_ip = req.source_ip;
        let request_epoch_seconds = req.request_epoch_seconds;
        parts.headers = req.into_raw_headers();
        let intake = request::RequestIntake::new(
            parts,
            self.host_id.clone(),
            EndpointKind::S3Only,
            transport_security,
            tls_version,
            source_ip,
            request_epoch_seconds,
        );
        let permit = Arc::new(tokio::sync::Semaphore::new(1))
            .try_acquire_owned()
            .unwrap();
        router::route_streaming(intake, &HttpRequestAdmission::new(permit))
            .map_err(router::StreamingEntryFailure::into_error)
    }

    #[cfg(test)]
    fn prepare_streaming_put(
        &self,
        req: S3Request,
        uses_aws_chunked_transport: bool,
    ) -> Result<contracts::PreparedStream, ServerError> {
        let router::StreamingRoute::PutObject(selected) = self.streaming_route_for_test(req)?
        else {
            panic!("streaming PUT fixture must target an ordinary PutObject");
        };
        StreamingPutRequest::new(selected)
            .prepare(self, uses_aws_chunked_transport)
            .map_err(contracts::Failure::into_error)
            .into_result()
    }

    /// Start a stream-backed `PutObject` session after the body has exceeded
    /// one internal segment.
    fn start_streaming_put_session(
        &self,
        ctx: &StreamingPutContext,
    ) -> Result<SessionId, ServerError> {
        let _trace = observability::AttachedTrace::new(ctx.trace.clone());
        observability::trace_scope!(
            TRACE_TARGET,
            "HttpFrontend::start_streaming_put_session",
            "bucket={:?} key={:?}",
            ctx.bucket(),
            ctx.key()
        );
        ctx.with_authorized_write(|authorized_write| {
            self.coordinator
                .begin_stream_put_session_with_storage_admission_and_cleanup_deadline(
                    &ctx.storage_route_admission,
                    authorized_write,
                    ctx.storage_route_admission.authority_valid_until_ms(),
                )
        })
    }

    /// Append a segment to a streaming session.
    fn streaming_append_segment(
        &self,
        ctx: &StreamingPutContext,
        session_id: &SessionId,
        segment_index: u32,
        data: &[u8],
    ) -> Result<(), ServerError> {
        let _trace = observability::AttachedTrace::new(ctx.trace.clone());
        observability::trace_scope!(
            TRACE_TARGET,
            "HttpFrontend::streaming_append_segment",
            "bucket={:?} key={:?} segment_index={} bytes={}",
            ctx.bucket(),
            ctx.key(),
            segment_index,
            data.len()
        );
        self.coordinator
            .append_stream_put_data_with_storage_admission(
                &ctx.storage_route_admission,
                &crate::coordinator::AppendStreamPutRequest {
                    bucket: ctx.bucket(),
                    key: ctx.key(),
                    session_id,
                    segment_index,
                    data,
                    sse_customer: ctx.sse_customer.as_ref(),
                },
            )
    }

    fn heartbeat_streaming_put_object(
        &self,
        ctx: &StreamingPutContext,
        session_id: &SessionId,
    ) -> Result<(), ServerError> {
        let _trace = observability::AttachedTrace::new(ctx.trace.clone());
        self.coordinator
            .heartbeat_stream_put_session_with_storage_admission(
                &ctx.storage_route_admission,
                ctx.bucket(),
                ctx.key(),
                session_id,
            )
    }

    fn heartbeat_streaming_post_object(
        &self,
        ctx: &StreamingPostContext,
    ) -> Result<(), ServerError> {
        let _trace = observability::AttachedTrace::new(ctx.trace.clone());
        self.coordinator
            .heartbeat_stream_put_session_with_storage_admission(
                &ctx.storage_route_admission,
                ctx.bucket(),
                ctx.key(),
                ctx.session_id(),
            )
    }

    /// Commit a single-segment `PutObject` without creating a stream session.
    fn put_single_segment_object<T: AsRef<[u8]>>(
        &self,
        ready: serve::put_body::Ready<T>,
    ) -> Result<S3Response, ServerError> {
        let ctx = &ready.stream().ctx;
        let data = ready.payload().as_ref();
        let _trace = observability::AttachedTrace::new(ctx.trace.clone());
        observability::trace_scope!(
            TRACE_TARGET,
            "HttpFrontend::put_single_segment_object",
            "bucket={:?} key={:?} bytes={}",
            ctx.bucket(),
            ctx.key(),
            data.len()
        );
        let result = ctx.with_authorized_write(|authorized_write| {
            self.coordinator
                .commit_put_object_write_with_storage_admission(
                    &ctx.storage_route_admission,
                    &crate::coordinator::AuthorizedPutObjectCommitRequest {
                        data,
                        metadata: &ctx.metadata_blob,
                        system_metadata: ready.metadata(),
                        cond: &ctx.cond,
                    },
                    authorized_write,
                )
        })?;

        // UAT only. Hold the request open until the supervisor has verified
        // publication while polling this exact PUT. EOF means it declined.
        #[cfg(all(debug_assertions, feature = "test-history-frontend-exit"))]
        if ctx.key().as_str() == "history-exit"
            && std::env::var("ARGMIN_TEST_HISTORY_EXIT_BUCKET").as_deref()
                == Ok(ctx.bucket().as_str())
        {
            let placement = self
                .coordinator
                .object_payload_placement_diagnostic(ctx.bucket(), ctx.key());
            eprintln!(
                "history_exit_after_commit pid={} bucket={} key={} sha256={}\n{}history_exit_end",
                std::process::id(),
                ctx.bucket().as_str(),
                ctx.key().as_str(),
                auth::canonical::sha256_hex(data),
                placement.into_text(),
            );
            let mut release = String::new();
            if std::io::stdin().read_line(&mut release).is_ok() && release == "exit\n" {
                eprintln!("history_exit_released");
                std::process::exit(86);
            }
            std::process::exit(87);
        }

        let mut resp = S3Response::put_object(&result);
        apply_sse_customer_write_response_headers(&mut resp, ctx.sse_customer.as_ref());
        Ok(resp)
    }

    /// Only a verified promoted upload owns a session ready to publish.
    fn finalize_streaming_put(
        &self,
        ready: serve::put_body::Ready<SessionId>,
    ) -> Result<S3Response, ServerError> {
        let ctx = &ready.stream().ctx;
        let session_id = ready.payload();
        let total_size = ready.stream().size;
        let crc64 = ready.stream().crc64;
        let _trace = observability::AttachedTrace::new(ctx.trace.clone());
        observability::trace_scope!(
            TRACE_TARGET,
            "HttpFrontend::finalize_streaming_put",
            "bucket={:?} key={:?} bytes={}",
            ctx.bucket(),
            ctx.key(),
            total_size
        );
        let result = ctx.with_authorized_write(|authorized_write| {
            self.coordinator
                .finalize_authorized_stream_put_with_storage_admission(
                    &ctx.storage_route_admission,
                    &crate::coordinator::AuthorizedFinalizeStreamPutRequest {
                        session_id,
                        crc64,
                        total_size,
                        metadata_blob: &ctx.metadata_blob,
                        system_metadata: ready.metadata(),
                        cond: &ctx.cond,
                    },
                    authorized_write,
                )
        })?;

        let mut resp = S3Response::put_object(&result);
        apply_sse_customer_write_response_headers(&mut resp, ctx.sse_customer.as_ref());
        Ok(resp)
    }

    /// Abort a streaming session (best-effort cleanup).
    fn abort_streaming_put(&self, ctx: &StreamingPutContext, session_id: &SessionId) {
        let _trace = observability::AttachedTrace::new(ctx.trace.clone());
        observability::trace_scope!(
            TRACE_TARGET,
            "HttpFrontend::abort_streaming_put",
            "bucket={:?} key={:?}",
            ctx.bucket(),
            ctx.key()
        );
        let _ = self
            .coordinator
            .abort_stream_upload_with_retained_cleanup(&ctx.stream_cleanup, session_id);
    }

    /// Prepare a streaming `UploadPart` session.
    #[cfg(test)]
    fn prepare_streaming_part(
        &self,
        req: &S3Request,
        bucket: &str,
        key: &str,
        upload_id: &str,
        part_number: &str,
    ) -> Result<StreamingPartContext, ServerError> {
        self.prepare_streaming_part_with_cors(req, bucket, key, upload_id, part_number)
            .into_result()
    }

    fn prepare_streaming_part_with_cors(
        &self,
        req: &S3Request,
        bucket: &str,
        key: &str,
        upload_id: &str,
        part_number: &str,
    ) -> crate::coordinator::BucketCorsResult<StreamingPartContext, ServerError> {
        observability::trace_scope!(
            TRACE_TARGET,
            "HttpFrontend::prepare_streaming_part",
            "bucket={:?} key={:?} upload_id={:?} part_number={}",
            bucket,
            key,
            upload_id,
            part_number
        );
        let auth = match Self::require_content_sha256_for_sigv4_header_auth(req) {
            Ok(()) if req.header("origin").is_some() => {
                self.authenticate_object_with_cors_raw(req, bucket, false)
            }
            Ok(()) => crate::coordinator::BucketCorsResult::before_acquisition(
                self.authenticate_object_without_cors_raw(req, bucket, false),
            ),
            Err(error) => crate::coordinator::BucketCorsResult::before_acquisition(Err(error)),
        };
        auth.and_then(|auth| {
            self.coordinator
                .admit_storage_route_for_request()
                .map(|admission| (auth, admission))
        })
        .and_then_scoped(|(auth, storage_route_admission)| {
            let bucket_name = match parse_bucket_name(bucket) {
                Ok(bucket) => bucket,
                Err(error) => {
                    return crate::coordinator::BucketCorsResult::before_acquisition(Err(error))
                }
            };
            let region = if req.header("origin").is_some() {
                self.enforce_bucket_region_with_cors(&storage_route_admission, &bucket_name, &auth)
            } else {
                crate::coordinator::BucketCorsResult::before_acquisition(
                    self.enforce_bucket_region(&storage_route_admission, &bucket_name, &auth),
                )
            };
            region.and_then_scoped(|()| {
                let requester = match self.requester_from_auth(&auth, req) {
                    Ok(requester) => requester,
                    Err(error) => {
                        return crate::coordinator::BucketCorsResult::before_acquisition(Err(
                            error,
                        ));
                    }
                };
                let expected_bucket_owner = expected_bucket_owner(req).map(str::to_string);
                let target = self
                    .coordinator
                    .select_upload_part_target_on_admitted_route(
                        &storage_route_admission,
                        crate::coordinator::UploadPartTargetInput::new(
                            &bucket_name,
                            key,
                            upload_id,
                            requester.clone(),
                            expected_bucket_owner.as_deref(),
                        ),
                        req.header("origin").is_some(),
                    );
                target.and_then_scoped(|upload| {
                    let prepared: Result<
                        crate::coordinator::BucketCorsResult<StreamingPartContext, ServerError>,
                        ServerError,
                    > = (|| {
                        let content_md5 =
                            validate_request_checksum_headers(req, false, false)?.content_md5;
                        let claimed_checksum = extract_checksum_header(req)?;
                        let sse_customer_request = parse_sse_customer_request(req)?;
                        let mut checksum_response: Vec<(String, String)> = Vec::new();
                        for (_, header) in checksum_headers() {
                            if let Some(val) = req.header(header) {
                                checksum_response.push((header.to_string(), val.to_string()));
                            }
                        }

                        let part_number = request::parse_upload_part_number_value(part_number)?;
                        let binding_upload_id = upload.upload_id().clone();
                        let binding_bucket = upload.object.bucket.name.clone();
                        let binding_key = upload.object.key.clone();
                        let stream_cleanup = self.coordinator.retained_stream_upload_cleanup(
                            &storage_route_admission,
                            &binding_bucket,
                            &binding_key,
                        )?;
                        let begin_request = BeginStreamPartRequest {
                            upload,
                            part_number,
                            policy_context: crate::coordinator::PutObjectPolicyContext::default()
                                .with_sse_customer_algorithm(
                                    sse_customer_request
                                        .as_ref()
                                        .map(SseCustomerRequest::algorithm),
                                )
                                .with_object_creation_operation(false),
                            sse_customer: sse_customer_request.as_ref(),
                        };
                        let begin = if req.header("origin").is_some() {
                            self.coordinator
                                .begin_stream_part_with_cors_on_admitted_route(
                                    &storage_route_admission,
                                    &begin_request,
                                )
                        } else {
                            crate::coordinator::BucketCorsResult::before_acquisition(
                                self.coordinator.begin_stream_part_on_admitted_route(
                                    &storage_route_admission,
                                    &begin_request,
                                ),
                            )
                        };
                        Ok(begin.and_then(|begin| {
                            Ok(StreamingPartContext {
                                trace: current_trace_context(),
                                storage_route_admission,
                                stream_cleanup,
                                binding: StreamPartBinding::new(
                                    StreamObjectBinding::new(
                                        begin.session_id,
                                        binding_bucket,
                                        binding_key,
                                    ),
                                    binding_upload_id,
                                    part_number,
                                ),
                                requester,
                                expected_bucket_owner: expected_bucket_owner.clone(),
                                checksum: StreamingPartChecksumContract {
                                    content_md5,
                                    upload_checksum_algorithm: begin.checksum_algorithm,
                                    claim: claimed_checksum,
                                    response_headers: ChecksumResponseHeaders(checksum_response),
                                },
                                sse_customer: begin.sse_customer,
                                auth_mode: auth.mode,
                                streaming_signing: auth.streaming,
                            })
                        }))
                    })();
                    prepared.unwrap_or_else(|error| {
                        crate::coordinator::BucketCorsResult::before_acquisition(Err(error))
                    })
                })
            })
        })
    }

    /// Append a segment to a streaming `UploadPart` session.
    fn streaming_append_part_segment(
        &self,
        ctx: &StreamingPartContext,
        segment_index: u32,
        data: &[u8],
    ) -> Result<(), ServerError> {
        let _trace = observability::AttachedTrace::new(ctx.trace.clone());
        observability::trace_scope!(
            TRACE_TARGET,
            "HttpFrontend::streaming_append_part_segment",
            "bucket={:?} key={:?} upload_id={:?} part_number={} segment_index={} bytes={}",
            ctx.bucket(),
            ctx.key(),
            ctx.upload_id(),
            ctx.part_number(),
            segment_index,
            data.len()
        );
        self.coordinator.append_stream_part_data_on_admitted_route(
            &ctx.storage_route_admission,
            &crate::coordinator::AppendStreamPartRequest {
                bucket: ctx.bucket().clone(),
                key: ctx.key().clone(),
                upload_id: ctx.upload_id(),
                session_id: ctx.session_id(),
                part_number: ctx.part_number(),
                segment_index,
                data,
                sse_customer: ctx
                    .sse_customer
                    .as_ref()
                    .map(SseCustomerWriteContext::request),
            },
        )
    }

    /// Finalize a streaming `UploadPart` session and return an `S3Response`.
    ///
    /// `trailer_checksums` contains checksum headers from aws-chunked trailers.
    /// `computed_checksum` is the incrementally computed checksum (algo, bytes).
    #[allow(clippy::too_many_arguments)]
    fn finalize_streaming_part(
        &self,
        ctx: &StreamingPartContext,
        crc64: u64,
        total_size: u64,
        trailer_checksums: &[(String, String)],
        computed_checksum: Option<RawChecksum>,
    ) -> Result<S3Response, ServerError> {
        let _trace = observability::AttachedTrace::new(ctx.trace.clone());
        observability::trace_scope!(
            TRACE_TARGET,
            "HttpFrontend::finalize_streaming_part",
            "bucket={:?} key={:?} upload_id={:?} part_number={} bytes={} trailer_checksums={}",
            ctx.bucket(),
            ctx.key(),
            ctx.upload_id(),
            ctx.part_number(),
            total_size,
            trailer_checksums.len()
        );
        // If trailer checksums are present, use the first one as the claimed
        // checksum (overriding any from request headers). Trailing checksums
        // take precedence since they are computed after the body is sent.
        let trailer_claim = if let Some((k, v)) = trailer_checksums.first() {
            match checksum_algo_from_header(k) {
                Some(algo) => Some(ChecksumClaim::from_base64(algo, v)?),
                None => None,
            }
        } else {
            None
        };
        let effective_claim = trailer_claim.as_ref().or(ctx.checksum.claim.as_ref());

        let result = self
            .coordinator
            .finalize_stream_part_with_storage_admission(
                &ctx.storage_route_admission,
                FinalizeStreamPartRequest {
                    upload: MultipartObjectRequest::new(
                        ctx.bucket().clone(),
                        ctx.key().clone(),
                        ctx.upload_id().clone(),
                        ctx.requester.clone(),
                        ctx.expected_bucket_owner.as_deref(),
                    ),
                    session_id: ctx.session_id(),
                    part_number: ctx.part_number(),
                    crc64,
                    total_size,
                    claimed_checksum: effective_claim,
                    computed_checksum,
                },
            )?;

        let sse_customer_headers = ctx
            .sse_customer
            .as_ref()
            .map(|sse_customer| sse_customer.request().response_headers());
        let mut resp = S3Response::upload_part(
            &result.etag,
            result.checksum.as_ref(),
            result.managed_encryption,
            sse_customer_headers.as_ref(),
        );
        // The coordinator's result already includes the checksum via
        // S3Response::upload_part. Only echo headers NOT already present
        // (e.g. x-amz-checksum-type). Trailer values take precedence.
        let already_set: Option<&str> = result
            .checksum
            .as_ref()
            .map(|c| c.algorithm().header_name());
        for (name, value) in &ctx.checksum.response_headers.0 {
            if already_set == Some(name.as_str()) {
                continue; // Already set by S3Response::upload_part
            }
            if let Some((_, tv)) = trailer_checksums.iter().find(|(k, _)| k == name) {
                resp.headers.push((name.clone(), tv.clone()));
            } else {
                resp.headers.push((name.clone(), value.clone()));
            }
        }
        for (name, value) in trailer_checksums {
            if already_set == Some(name.as_str()) {
                continue; // Already set by S3Response::upload_part
            }
            if !ctx
                .checksum
                .response_headers
                .0
                .iter()
                .any(|(k, _)| k == name)
            {
                resp.headers.push((name.clone(), value.clone()));
            }
        }
        Ok(resp)
    }

    /// Abort a streaming `UploadPart` session (best-effort cleanup).
    fn abort_streaming_part(&self, ctx: &StreamingPartContext) {
        let _trace = observability::AttachedTrace::new(ctx.trace.clone());
        observability::trace_scope!(
            TRACE_TARGET,
            "HttpFrontend::abort_streaming_part",
            "bucket={:?} key={:?} upload_id={:?} part_number={}",
            ctx.bucket(),
            ctx.key(),
            ctx.upload_id(),
            ctx.part_number()
        );
        let _ = self
            .coordinator
            .abort_stream_upload_with_retained_cleanup(&ctx.stream_cleanup, ctx.session_id());
        let _ = observability::emit_stream_upload_phase(
            &ctx.trace,
            TRACE_TARGET,
            observability::StreamUploadPhaseSummary {
                operation: "UploadPart",
                phase: observability::StreamUploadPhase::SessionAborted,
                bucket: ctx.bucket().as_str(),
                key: ctx.key().as_str(),
                upload_id: Some(ctx.upload_id().as_str()),
                part_number: Some(ctx.part_number()),
                session_id: Some(ctx.session_id().as_str()),
                segment_index: None,
                body_bytes_received: None,
                segment_bytes: None,
                segment_count: None,
            },
        );
    }
}

/// Session binding for a streaming object-scoped upload.
struct StreamObjectBinding {
    session_id: SessionId,
    bucket: BucketName,
    key: ObjectKey,
}

/// Session binding for a streaming multipart-part upload.
struct StreamPartBinding {
    object: StreamObjectBinding,
    upload_id: UploadId,
    part_number: u32,
}

/// Checksum response headers to echo back on a streaming response.
struct ChecksumResponseHeaders(Vec<(String, String)>);

/// Checksum contract for streaming `UploadPart`.
struct StreamingPartChecksumContract {
    content_md5: Option<ContentMd5Claim>,
    upload_checksum_algorithm: Option<ChecksumAlgorithm>,
    claim: Option<ChecksumClaim>,
    response_headers: ChecksumResponseHeaders,
}

/// Context for an in-progress streaming `PutObject`.
///
/// Created by `prepare_streaming_put`, used across async/blocking boundaries.
struct StreamingPutContext {
    trace: observability::TraceContext,
    storage_route_admission: storage::StorageClusterRouteAdmission,
    stream_cleanup: storage::RetainedStreamUploadCleanup,
    bucket: BucketName,
    key: ObjectKey,
    metadata_blob: crate::metadata_blob::MetadataBlob,
    system_metadata: SystemMetadata,
    cond: crate::conditional::WriteCondition,
    sse_customer: Option<SseCustomerRequest>,
    retain_until_header: Option<Box<str>>,
    authorized_write: RwLock<AuthorizedPutObjectWrite>,
    /// Authentication mode controls whether streaming payload markers activate
    /// aws-chunked decoding. AWS only does so for header SigV4.
    auth_mode: auth::AuthMode,
    /// Signing context for aws-chunked modes, None for unsigned/plain.
    streaming_signing: Option<auth::StreamingSigningContext>,
    // Release route, cleanup and authorization resources before admission can
    // wake a new request, including cancelled preparation task results.
    contract: Arc<contracts::Contract>,
}

/// Context for an in-progress streaming `PostObject`.
struct StreamingPostContext {
    trace: observability::TraceContext,
    storage_route_admission: storage::StorageClusterRouteAdmission,
    stream_cleanup: storage::RetainedStreamUploadCleanup,
    session_id: SessionId,
    metadata_blob: crate::metadata_blob::MetadataBlob,
    system_metadata: SystemMetadata,
    success_status: u16,
    success_redirect: Option<String>,
    response_location: Option<String>,
    post_policy: Option<auth::PreparedPostPolicy>,
    checksum: Option<ChecksumClaim>,
    sse_customer: Option<SseCustomerRequest>,
    authorized_write: AuthorizedPutObjectWrite,
}

/// Context for an in-progress streaming `UploadPart`.
///
/// Created by `prepare_streaming_part`, used across async/blocking boundaries.
struct StreamingPartContext {
    trace: observability::TraceContext,
    storage_route_admission: storage::StorageClusterRouteAdmission,
    stream_cleanup: storage::RetainedStreamUploadCleanup,
    binding: StreamPartBinding,
    requester: crate::coordinator::Requester,
    expected_bucket_owner: Option<String>,
    checksum: StreamingPartChecksumContract,
    sse_customer: Option<SseCustomerWriteContext>,
    /// Authentication mode controls whether streaming payload markers activate
    /// aws-chunked decoding. AWS only does so for header SigV4.
    auth_mode: auth::AuthMode,
    /// Signing context for aws-chunked modes, None for unsigned/plain.
    streaming_signing: Option<auth::StreamingSigningContext>,
}

impl StreamObjectBinding {
    fn new(session_id: SessionId, bucket: BucketName, key: ObjectKey) -> Self {
        Self {
            session_id,
            bucket,
            key,
        }
    }

    fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    fn bucket(&self) -> &BucketName {
        &self.bucket
    }

    fn key(&self) -> &ObjectKey {
        &self.key
    }
}

impl StreamPartBinding {
    fn new(object: StreamObjectBinding, upload_id: UploadId, part_number: u32) -> Self {
        Self {
            object,
            upload_id,
            part_number,
        }
    }

    fn session_id(&self) -> &SessionId {
        self.object.session_id()
    }

    fn bucket(&self) -> &BucketName {
        self.object.bucket()
    }

    fn key(&self) -> &ObjectKey {
        self.object.key()
    }

    fn upload_id(&self) -> &UploadId {
        &self.upload_id
    }

    fn part_number(&self) -> u32 {
        self.part_number
    }
}

impl StreamingPutContext {
    fn storage_route_admission(&self) -> &storage::StorageClusterRouteAdmission {
        &self.storage_route_admission
    }

    fn bucket(&self) -> &BucketName {
        &self.bucket
    }

    fn key(&self) -> &ObjectKey {
        &self.key
    }

    fn with_authorized_write<T>(&self, f: impl FnOnce(&AuthorizedPutObjectWrite) -> T) -> T {
        let guard = self.authorized_write.read().unwrap();
        f(&guard)
    }
}

impl StreamingPostContext {
    fn storage_route_admission(&self) -> &storage::StorageClusterRouteAdmission {
        &self.storage_route_admission
    }

    fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    fn bucket(&self) -> &BucketName {
        self.authorized_write.bucket_typed()
    }

    fn key(&self) -> &ObjectKey {
        self.authorized_write.key_typed()
    }
}

impl StreamingPartContext {
    fn storage_route_admission(&self) -> &storage::StorageClusterRouteAdmission {
        &self.storage_route_admission
    }

    fn session_id(&self) -> &SessionId {
        self.binding.session_id()
    }

    fn bucket(&self) -> &BucketName {
        self.binding.bucket()
    }

    fn key(&self) -> &ObjectKey {
        self.binding.key()
    }

    fn upload_id(&self) -> &UploadId {
        self.binding.upload_id()
    }

    fn part_number(&self) -> u32 {
        self.binding.part_number()
    }
}

fn percent_encode_location_path_segment(value: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(value.len());
    for &b in value.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => {
                out.push('%');
                out.push(HEX[(b >> 4) as usize] as char);
                out.push(HEX[(b & 0x0F) as usize] as char);
            }
        }
    }
    out
}

fn percent_encode_location_key(value: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(value.len());
    for &b in value.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(b as char);
            }
            _ => {
                out.push('%');
                out.push(HEX[(b >> 4) as usize] as char);
                out.push(HEX[(b & 0x0F) as usize] as char);
            }
        }
    }
    out
}

#[cfg(test)]
fn raw_response_to_hyper(
    response: S3Response,
    admission: Option<HttpRequestAdmission>,
    stream_read_chunk_size: usize,
    diagnostics: ResponseFailureDiagnostics,
    context: ResponseTraceMeta,
) -> http::Response<S3HyperBody> {
    s3_response_to_hyper(
        DispatchedResponse::legacy(response, &context),
        admission,
        stream_read_chunk_size,
        diagnostics,
    )
}

fn parse_max_keys<S: AsRef<str>>(raw: Option<S>) -> Result<u32, ServerError> {
    Ok(parse_u32_or_default(raw, 1000, "invalid max-keys")?.min(S3_MAX_LIST_KEYS))
}

fn parse_s3_list_limit(
    raw: Option<impl AsRef<str>>,
    argument_name: &str,
) -> Result<u32, ServerError> {
    Ok(parse_optional_s3_list_integer(raw, argument_name)?
        .unwrap_or(1000)
        .min(S3_MAX_LIST_KEYS))
}

fn parse_requested_max_keys<S: AsRef<str>>(raw: Option<S>) -> Result<u32, ServerError> {
    parse_u32_or_default(raw, 1000, "invalid max-keys")
}

/// Checksum algorithms and their corresponding `x-amz-checksum-*` value headers.
fn checksum_headers() -> impl Iterator<Item = (ChecksumAlgorithm, &'static str)> {
    ChecksumAlgorithm::ALL
        .into_iter()
        .map(|algorithm| (algorithm, algorithm.header_name()))
}

const SSE_C_ALGORITHM_HEADER: &str = "x-amz-server-side-encryption-customer-algorithm";
const SSE_C_KEY_HEADER: &str = "x-amz-server-side-encryption-customer-key";
const SSE_C_KEY_MD5_HEADER: &str = "x-amz-server-side-encryption-customer-key-md5";
const SSE_HEADER: &str = "x-amz-server-side-encryption";
const SSE_KMS_KEY_ID_HEADER: &str = "x-amz-server-side-encryption-aws-kms-key-id";
const SSE_C_COPY_SOURCE_ALGORITHM_HEADER: &str =
    "x-amz-copy-source-server-side-encryption-customer-algorithm";
const SSE_C_COPY_SOURCE_KEY_HEADER: &str = "x-amz-copy-source-server-side-encryption-customer-key";
const SSE_C_COPY_SOURCE_KEY_MD5_HEADER: &str =
    "x-amz-copy-source-server-side-encryption-customer-key-md5";

fn parse_sse_customer_request(req: &S3Request) -> Result<Option<SseCustomerRequest>, ServerError> {
    encryption::customer(req).map_err(Into::into)
}

fn parse_form_field_once<'a>(
    form_fields: &'a [(String, String)],
    name: &str,
) -> Result<Option<&'a str>, ServerError> {
    let mut matches = form_fields
        .iter()
        .filter(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str());
    let first = matches.next();
    if matches.next().is_some() {
        return Err(ServerError::InvalidRequest {
            reason: format!("duplicate form field: {name}"),
        });
    }
    Ok(first)
}

fn post_checksum_claim_from_fields(
    form_fields: &[(String, String)],
) -> Result<Option<ChecksumClaim>, ServerError> {
    let declared_algorithm = parse_form_field_once(form_fields, "x-amz-checksum-algorithm")?;
    let mut claim: Option<ChecksumClaim> = None;

    for (algorithm, header) in checksum_headers() {
        let Some(value) = parse_form_field_once(form_fields, header)? else {
            continue;
        };
        if claim.is_some() {
            return Err(ServerError::InvalidRequest {
                reason: "only one checksum field may be specified".to_string(),
            });
        }
        if let Some(declared) = declared_algorithm {
            let algorithm_name = algorithm.as_str();
            if !declared.eq_ignore_ascii_case(algorithm_name) {
                return Err(ServerError::InvalidRequest {
                    reason: format!(
                        "checksum algorithm mismatch: field says {declared} but got {algorithm_name}"
                    ),
                });
            }
        }
        claim = Some(ChecksumClaim::from_base64(algorithm, value)?);
    }

    Ok(claim)
}

fn parse_sse_customer_form_fields(
    transport_security: TransportSecurity,
    form_fields: &[(String, String)],
) -> Result<Option<SseCustomerRequest>, ServerError> {
    encryption::form(
        transport_security,
        parse_form_field_once(form_fields, SSE_C_ALGORITHM_HEADER)?,
        parse_form_field_once(form_fields, SSE_C_KEY_HEADER)?,
        parse_form_field_once(form_fields, SSE_C_KEY_MD5_HEADER)?,
    )
    .map_err(Into::into)
}

fn parse_sse_customer_copy_source_request(
    req: &S3Request,
) -> Result<Option<SseCustomerRequest>, ServerError> {
    encryption::customer_with_names(
        req,
        [
            SSE_C_COPY_SOURCE_ALGORITHM_HEADER,
            SSE_C_COPY_SOURCE_KEY_HEADER,
            SSE_C_COPY_SOURCE_KEY_MD5_HEADER,
        ],
    )
    .map_err(Into::into)
}

fn apply_sse_customer_write_response_headers(
    resp: &mut S3Response,
    sse_customer: Option<&SseCustomerRequest>,
) {
    let Some(sse_customer) = sse_customer else {
        return;
    };
    resp.headers.push((
        SSE_C_ALGORITHM_HEADER.to_string(),
        SSE_CUSTOMER_ALGORITHM.to_string(),
    ));
    resp.headers.push((
        SSE_C_KEY_MD5_HEADER.to_string(),
        sse_customer.response_headers().key_md5_b64,
    ));
}

enum ManagedEncryptionError {
    Duplicate(&'static str),
    InvalidArgument { reason: String },
    Kms,
}

impl From<ManagedEncryptionError> for ServerError {
    fn from(value: ManagedEncryptionError) -> Self {
        match value {
            ManagedEncryptionError::Duplicate(header) => Self::InvalidRequest {
                reason: format!("duplicate header: {header}"),
            },
            ManagedEncryptionError::InvalidArgument { reason } => Self::InvalidArgument { reason },
            ManagedEncryptionError::Kms => Self::NotImplemented {
                feature: "SSE-KMS object encryption".to_owned(),
            },
        }
    }
}

fn parse_managed_encryption_request(
    req: &S3Request,
    sse_customer_present: bool,
) -> Result<Option<ManagedEncryptionAlgorithm>, ManagedEncryptionError> {
    for header in [SSE_HEADER, SSE_KMS_KEY_ID_HEADER] {
        if header_count(req, header) > 1 {
            return Err(ManagedEncryptionError::Duplicate(header));
        }
    }

    let server_side_encryption = req.header(SSE_HEADER);
    let kms_key_id = req.header(SSE_KMS_KEY_ID_HEADER);

    if sse_customer_present && (server_side_encryption.is_some() || kms_key_id.is_some()) {
        return Err(ManagedEncryptionError::InvalidArgument {
            reason: "x-amz-server-side-encryption may not be used with SSE-C headers".to_string(),
        });
    }

    match (server_side_encryption, kms_key_id) {
        (None, None) => Ok(None),
        (None, Some(_)) => Err(ManagedEncryptionError::InvalidArgument {
            reason:
                "x-amz-server-side-encryption-aws-kms-key-id requires x-amz-server-side-encryption: aws:kms"
                    .to_string(),
        }),
        (Some("AES256"), None) => Ok(Some(ManagedEncryptionAlgorithm::Aes256)),
        (Some("AES256"), Some(_)) => Err(ManagedEncryptionError::InvalidArgument {
            reason:
                "x-amz-server-side-encryption-aws-kms-key-id may not be used with x-amz-server-side-encryption: AES256"
                    .to_string(),
        }),
        (Some("aws:kms"), _) => Err(ManagedEncryptionError::Kms),
        (Some(other), _) => Err(ManagedEncryptionError::InvalidArgument {
            reason: format!("invalid x-amz-server-side-encryption value: {other}"),
        }),
    }
}

fn parse_managed_encryption_form_fields(
    form_fields: &[(String, String)],
    sse_customer_present: bool,
) -> Result<Option<ManagedEncryptionAlgorithm>, ServerError> {
    let server_side_encryption = parse_form_field_once(form_fields, SSE_HEADER)?;
    let kms_key_id = parse_form_field_once(form_fields, SSE_KMS_KEY_ID_HEADER)?;

    if sse_customer_present && (server_side_encryption.is_some() || kms_key_id.is_some()) {
        return Err(ServerError::InvalidArgument {
            reason: "x-amz-server-side-encryption may not be used with SSE-C headers".to_string(),
        });
    }

    match (server_side_encryption, kms_key_id) {
        (None, None) => Ok(None),
        (None, Some(_)) => Err(ServerError::InvalidArgument {
            reason:
                "x-amz-server-side-encryption-aws-kms-key-id requires x-amz-server-side-encryption: aws:kms"
                    .to_string(),
        }),
        (Some("AES256"), None) => Ok(Some(ManagedEncryptionAlgorithm::Aes256)),
        (Some("AES256"), Some(_)) => Err(ServerError::InvalidArgument {
            reason:
                "x-amz-server-side-encryption-aws-kms-key-id may not be used with x-amz-server-side-encryption: AES256"
                    .to_string(),
        }),
        (Some("aws:kms"), _) => Err(ServerError::NotImplemented {
            feature: "SSE-KMS POST object encryption".to_string(),
        }),
        (Some(other), _) => Err(ServerError::InvalidArgument {
            reason: format!("invalid x-amz-server-side-encryption value: {other}"),
        }),
    }
}

/// Header validation has no knowledge of operation-specific XML formats.
enum ReadEncryptionError {
    Duplicate(&'static str),
    Unsupported(ManagedEncryptionReadHeader),
}

impl ReadEncryptionError {
    fn into_source(self) -> ServerError {
        match self {
            Self::Duplicate(header) => ServerError::InvalidRequest {
                reason: format!("duplicate header: {header}"),
            },
            Self::Unsupported(header) => ServerError::InvalidManagedEncryptionReadHeader { header },
        }
    }
}

fn validate_read_encryption_headers(req: &S3Request) -> Result<(), ReadEncryptionError> {
    for header in [SSE_HEADER, SSE_KMS_KEY_ID_HEADER] {
        if header_count(req, header) > 1 {
            return Err(ReadEncryptionError::Duplicate(header));
        }
    }
    reject_managed_read_headers(req).map_err(ReadEncryptionError::Unsupported)
}

fn reject_managed_read_headers(req: &S3Request) -> Result<(), ManagedEncryptionReadHeader> {
    if let Some(value) = req.header(SSE_HEADER) {
        return Err(ManagedEncryptionReadHeader::ServerSideEncryption {
            value: value.to_string(),
        });
    }
    if let Some(value) = req.header(SSE_KMS_KEY_ID_HEADER) {
        return Err(ManagedEncryptionReadHeader::KmsKeyId {
            value: value.to_string(),
        });
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ContentMd5Claim([u8; 16]);

impl ContentMd5Claim {
    fn from_request(req: &S3Request) -> Result<Option<Self>, ServerError> {
        if header_count(req, "content-md5") > 1 {
            return Err(ServerError::InvalidDigest);
        }
        let Some(header) = req.header("content-md5") else {
            return Ok(None);
        };

        Self::parse(header)
            .map(Some)
            .ok_or(ServerError::InvalidDigest)
    }

    fn parse(value: &str) -> Option<Self> {
        use base64::Engine;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(value)
            .ok()?;
        Some(Self(bytes.try_into().ok()?))
    }

    fn verify(self, actual: &[u8; 16]) -> Result<(), ServerError> {
        if self.0 == *actual {
            Ok(())
        } else {
            Err(ServerError::ContentMd5Mismatch)
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RequestChecksumRequirement {
    ContentMd5OrChecksumHeader,
    PutBucketLifecycle,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct RequestChecksumState {
    content_md5: Option<ContentMd5Claim>,
    has_checksum_header: bool,
}

fn parse_checksum_algorithm_value(value: &str) -> Option<ChecksumAlgorithm> {
    ChecksumAlgorithm::ALL
        .into_iter()
        .find(|algorithm| value.eq_ignore_ascii_case(algorithm.as_str()))
}

fn parse_checksum_algorithm_header_value(value: &str) -> Result<ChecksumAlgorithm, ServerError> {
    parse_checksum_algorithm_value(value).ok_or_else(ServerError::unsupported_checksum_algorithm)
}

const SDK_CHECKSUM_MISSING:&str="x-amz-sdk-checksum-algorithm specified, but no corresponding x-amz-checksum-* or x-amz-trailer headers were found.";
const SDK_CHECKSUM_INVALID: &str = "Value for x-amz-sdk-checksum-algorithm header is invalid.";

fn validate_sdk_checksum_algorithm(
    req: &S3Request,
    checksum_header_algorithm: Option<ChecksumAlgorithm>,
) -> Result<(), ServerError> {
    let sdk_header = "x-amz-sdk-checksum-algorithm";
    if header_count(req, sdk_header) > 1 {
        return Err(ServerError::InvalidRequest {
            reason: format!("duplicate header: {sdk_header}"),
        });
    }
    let Some(declared) = req.header(sdk_header) else {
        return Ok(());
    };
    let actual = checksum_header_algorithm.ok_or_else(|| ServerError::InvalidRequestHostId {
        reason: SDK_CHECKSUM_MISSING.into(),
    })?;
    if !declared.eq_ignore_ascii_case(actual.as_str()) {
        return Err(ServerError::InvalidRequestHostId {
            reason: SDK_CHECKSUM_INVALID.into(),
        });
    }
    Ok(())
}

fn validate_request_checksum_headers(
    req: &S3Request,
    verify_body: bool,
    validate_sdk_algorithm: bool,
) -> Result<RequestChecksumState, ServerError> {
    let checksum_header = extract_encoded_checksum_header(req)?;
    let has_checksum_header = checksum_header.is_some();
    if validate_sdk_algorithm {
        validate_sdk_checksum_algorithm(
            req,
            checksum_header
                .as_ref()
                .map(EncodedChecksumClaim::algorithm),
        )?;
    }

    let content_md5 = ContentMd5Claim::from_request(req)?;
    if let Some(claim) = content_md5.filter(|_| verify_body) {
        let actual = argmin_crypto::digest::md5(&req.body);
        let mut actual_bytes = [0u8; 16];
        actual_bytes.copy_from_slice(actual.as_ref());
        claim.verify(&actual_bytes)?;
    }
    validate_encoded_checksum(req, checksum_header, verify_body)?;

    Ok(RequestChecksumState {
        content_md5,
        has_checksum_header,
    })
}

fn require_request_checksum(
    req: &S3Request,
    requirement: RequestChecksumRequirement,
) -> Result<RequestChecksumState, ServerError> {
    let state = validate_request_checksum_headers(req, true, true)?;
    if state.content_md5.is_none() && !state.has_checksum_header {
        let reason = match requirement {
            RequestChecksumRequirement::ContentMd5OrChecksumHeader => {
                "Missing required header for this request: Content-MD5 OR x-amz-checksum-*"
            }
            RequestChecksumRequirement::PutBucketLifecycle => {
                "Missing required header for this request: Content-MD5"
            }
        };
        return Err(ServerError::InvalidRequest {
            reason: reason.into(),
        });
    }
    Ok(state)
}

/// Map a checksum header name (e.g. `x-amz-checksum-crc32`) to its
/// `ChecksumAlgorithm`. Returns `None` for unrecognized headers.
fn checksum_algo_from_header(header: &str) -> Option<ChecksumAlgorithm> {
    ChecksumAlgorithm::from_header_name(header)
}

// Legacy operations keep their own errors and verification order.
fn validate_encoded_checksum(
    req: &S3Request,
    claim: Option<EncodedChecksumClaim>,
    verify_body: bool,
) -> Result<(), ServerError> {
    use base64::Engine;
    let Some(claim) = claim else {
        return Ok(());
    };
    let algorithm = claim.algorithm();
    let header = algorithm.header_name();
    ChecksumClaim::from_base64(algorithm, claim.encoded_value()).map_err(|_| {
        ServerError::InvalidRequest {
            reason: format!("Value for {header} header is invalid."),
        }
    })?;

    if verify_body {
        let actual = checksum::compute_checksum(algorithm, &req.body);
        let actual_b64 = base64::engine::general_purpose::STANDARD.encode(actual.bytes());
        if claim.encoded_value() != actual_b64 {
            return Err(ServerError::ChecksumDigestMismatch {
                algorithm: algorithm.as_str().to_string(),
            });
        }
    }
    Ok(())
}

/// Count how many times a header name appears in the request.
fn header_count(req: &S3Request, name: &str) -> usize {
    req.header_count(name)
}

fn first_duplicate_header_value<'a>(req: &'a S3Request, name: &'a str) -> Option<&'a str> {
    req.header_values(name).nth(1)
}

enum InlineHeaderError {
    Multiple,
    Duplicate(&'static str, String),
}

fn inline_checksum_header(
    req: &S3Request,
) -> Result<Option<(ChecksumAlgorithm, &str)>, InlineHeaderError> {
    let mut found = None;
    let mut multiple = false;
    for (algorithm, header) in checksum_headers() {
        if let Some(value) = req.header(header) {
            if let Some(duplicate) = first_duplicate_header_value(req, header) {
                return Err(InlineHeaderError::Duplicate(header, duplicate.to_owned()));
            }
            // A duplicate of any header takes precedence over distinct algorithms.
            multiple |= found.replace((algorithm, value)).is_some();
        }
    }
    if multiple {
        return Err(InlineHeaderError::Multiple);
    }
    Ok(found)
}

fn extract_encoded_checksum_header(
    req: &S3Request,
) -> Result<Option<EncodedChecksumClaim>, ServerError> {
    inline_checksum_header(req)
        .map(|header| header.map(|(a, value)| EncodedChecksumClaim::new(a, value.to_owned())))
        .map_err(|error| match error {
            InlineHeaderError::Multiple => ServerError::InvalidRequest {
                reason: "only one checksum header may be specified".into(),
            },
            InlineHeaderError::Duplicate(header, value) => ServerError::DuplicateChecksumHeader {
                header: header.into(),
                value,
            },
        })
}

/// Extract a claimed checksum from request headers, decoded and validated.
///
/// Used by `UploadPart` and streaming paths where the value is always plain base64.
fn extract_checksum_header(req: &S3Request) -> Result<Option<ChecksumClaim>, ServerError> {
    match extract_encoded_checksum_header(req)? {
        Some(claim) => Ok(Some(ChecksumClaim::from_base64(
            claim.algorithm(),
            claim.encoded_value(),
        )?)),
        None => Ok(None),
    }
}

fn parse_create_bucket_acl(
    req: &S3Request,
) -> Result<crate::coordinator::CreateBucketAcl, ServerError> {
    let acl_grants = parse_acl_grants_headers_with_options(req, true)?;
    match req.header("x-amz-acl") {
        Some(_) if acl_grants.is_some() => Err(ServerError::InvalidArgument {
            reason: "x-amz-acl cannot be combined with x-amz-grant-* headers".to_string(),
        }),
        Some("private") => Ok(crate::coordinator::CreateBucketAcl::Canned(
            crate::coordinator::BucketAcl::Private,
        )),
        Some("public-read") => Ok(crate::coordinator::CreateBucketAcl::Canned(
            crate::coordinator::BucketAcl::PublicRead,
        )),
        Some("public-read-write") => Ok(crate::coordinator::CreateBucketAcl::Canned(
            crate::coordinator::BucketAcl::PublicReadWrite,
        )),
        Some("authenticated-read") => Ok(crate::coordinator::CreateBucketAcl::Canned(
            crate::coordinator::BucketAcl::AuthenticatedRead,
        )),
        Some(other) => Err(ServerError::InvalidArgument {
            reason: format!("unsupported x-amz-acl value: {other}"),
        }),
        None => Ok(acl_grants
            .map(crate::coordinator::CreateBucketAcl::Grants)
            .unwrap_or_default()),
    }
}

const ACL_GRANT_HEADERS: [(&str, s3_types::AclPermission); 5] = [
    ("x-amz-grant-read", s3_types::AclPermission::Read),
    ("x-amz-grant-write", s3_types::AclPermission::Write),
    ("x-amz-grant-read-acp", s3_types::AclPermission::ReadAcp),
    ("x-amz-grant-write-acp", s3_types::AclPermission::WriteAcp),
    (
        "x-amz-grant-full-control",
        s3_types::AclPermission::FullControl,
    ),
];

fn has_acl_grant_headers(req: &S3Request) -> bool {
    ACL_GRANT_HEADERS
        .iter()
        .any(|(name, _)| req.header_count(name) > 0)
}

fn parse_acl_grant_header_value(
    value: &str,
    permission: s3_types::AclPermission,
    allow_unquoted_values: bool,
) -> Result<Vec<s3_types::AclGrant>, ServerError> {
    let mut grants = Vec::new();
    let mut remaining = value.trim();
    if remaining.is_empty() {
        return Err(ServerError::InvalidArgument {
            reason: "empty ACL grant header value".to_string(),
        });
    }

    while !remaining.is_empty() {
        let (grantee_kind, rest) =
            remaining
                .split_once('=')
                .ok_or_else(|| ServerError::InvalidArgument {
                    reason: format!("invalid ACL grant header entry: {remaining}"),
                })?;
        let grantee_kind = grantee_kind.trim();
        let rest = rest.trim_start();
        let (grantee_value, next) = if let Some(quoted) = rest.strip_prefix('"') {
            let quote_end = quoted
                .find('"')
                .ok_or_else(|| ServerError::InvalidArgument {
                    reason: format!("invalid ACL grant header entry: {remaining}"),
                })?;
            (&quoted[..quote_end], &quoted[quote_end + 1..])
        } else if allow_unquoted_values {
            let value_end = rest.find(',').unwrap_or(rest.len());
            (rest[..value_end].trim_end(), &rest[value_end..])
        } else {
            return Err(ServerError::InvalidArgument {
                reason: format!("invalid ACL grant header entry: {remaining}"),
            });
        };
        if grantee_value.is_empty() {
            return Err(ServerError::InvalidArgument {
                reason: format!("invalid ACL grant header entry: {remaining}"),
            });
        }
        let grantee = match grantee_kind {
            "id" => s3_types::AclGrantee::CanonicalUser(
                s3_types::CanonicalUserId::new(grantee_value).ok_or_else(|| {
                    ServerError::InvalidArgument {
                        reason: "invalid canonical user ID in ACL grant header".to_string(),
                    }
                })?,
            ),
            "uri" => s3_types::AclGrantee::parse_group_uri(grantee_value).ok_or_else(|| {
                ServerError::InvalidArgument {
                    reason: format!("unsupported ACL group URI: {grantee_value}"),
                }
            })?,
            other => {
                return Err(ServerError::InvalidArgument {
                    reason: format!("unsupported ACL grant header grantee: {other}"),
                });
            }
        };
        grants.push(s3_types::AclGrant::new(grantee, permission));

        remaining = next.trim_start();
        if remaining.is_empty() {
            break;
        }
        remaining = remaining
            .strip_prefix(',')
            .ok_or_else(|| ServerError::InvalidArgument {
                reason: format!("invalid ACL grant header entry: {remaining}"),
            })?;
        remaining = remaining.trim_start();
        if remaining.is_empty() {
            return Err(ServerError::InvalidArgument {
                reason: format!("invalid ACL grant header entry: {value}"),
            });
        }
    }

    Ok(grants)
}

fn parse_acl_grants_headers_with_options(
    req: &S3Request,
    allow_unquoted_values: bool,
) -> Result<Option<s3_types::AclGrants>, ServerError> {
    if !has_acl_grant_headers(req) {
        return Ok(None);
    }

    let mut grants = Vec::new();
    for (header_name, permission) in ACL_GRANT_HEADERS {
        for raw_value in req.raw_headers().get_all(header_name).iter() {
            let value = std::str::from_utf8(raw_value.as_bytes()).map_err(|_| {
                ServerError::InvalidArgument {
                    reason: format!("invalid UTF-8 in ACL grant header {header_name}"),
                }
            })?;
            grants.extend(parse_acl_grant_header_value(
                value,
                permission,
                allow_unquoted_values,
            )?);
        }
    }
    Ok(Some(s3_types::AclGrants::new(grants)))
}

fn parse_acl_grants_headers(req: &S3Request) -> Result<Option<s3_types::AclGrants>, ServerError> {
    parse_acl_grants_headers_with_options(req, false)
}

fn parse_acl_grants(req: &S3Request) -> Result<s3_types::AclGrants, ServerError> {
    let header_grants = parse_acl_grants_headers(req)?;
    if !req.body.is_empty() {
        if header_grants.is_some() {
            return Err(ServerError::InvalidArgument {
                reason: "ACL XML body cannot be combined with x-amz-grant-* headers".to_string(),
            });
        }
        return xml::parse_acl_xml(&req.body);
    }
    if let Some(grants) = header_grants {
        return Ok(grants);
    }
    Err(ServerError::InvalidArgument {
        reason: "missing ACL XML body".to_string(),
    })
}

fn put_object_write_acl_from_components<'a>(
    acl_header: Option<&'a str>,
    acl_grants: Option<&s3_types::AclGrants>,
) -> crate::coordinator::PutObjectWriteAcl<'a> {
    match (acl_header, acl_grants) {
        (Some(header), None) => parse_put_object_acl(Some(header)).into(),
        (None, Some(grants)) => crate::coordinator::PutObjectWriteAcl::Grants(grants.clone()),
        (None, None) => crate::coordinator::PutObjectWriteAcl::None,
        (Some(_), Some(_)) => unreachable!("validated before constructing object write ACL"),
    }
}

fn parse_put_object_write_acl(
    req: &S3Request,
) -> Result<crate::coordinator::PutObjectWriteAcl<'_>, ServerError> {
    let acl_grants = parse_acl_grants_headers(req)?;
    if req.header("x-amz-acl").is_some() && acl_grants.is_some() {
        return Err(ServerError::InvalidArgument {
            reason: "x-amz-acl cannot be combined with x-amz-grant-* headers".to_string(),
        });
    }
    Ok(put_object_write_acl_from_components(
        req.header("x-amz-acl"),
        acl_grants.as_ref(),
    ))
}

fn put_object_policy_context_from_request<'a>(
    grants: PutObjectGrantHeaders<'a>,
    tags: Option<&'a s3_types::TagSet>,
    copy: Option<(&'a str, Option<&'a str>)>,
    website_redirect_location: Option<&'a str>,
    canned_acl: Option<&'a str>,
    encryption: crate::coordinator::WriteEncryptionRequest<'a>,
    conditions: PutObjectConditionalHeaders<'a>,
) -> crate::coordinator::PutObjectPolicyContext<'a> {
    put_object_policy_context_from_request_fields(PutObjectPolicyContextFields {
        tags,
        copy_source: copy.map(|(source, _)| source),
        metadata_directive: copy.and_then(|(_, directive)| directive),
        canned_acl,
        website_redirect_location,
        managed_encryption: encryption.explicit_managed_encryption(),
        sse_customer_algorithm: encryption
            .sse_customer_request()
            .map(SseCustomerRequest::algorithm),
        grants,
        conditions,
    })
}

fn if_match_header_entity_tag_value(value: &str) -> &str {
    value
        .strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))
        .unwrap_or(value)
}

#[derive(Clone, Copy, Default)]
struct PutObjectGrantHeaders<'a> {
    grant_read: Option<&'a str>,
    grant_write: Option<&'a str>,
    grant_read_acp: Option<&'a str>,
    grant_write_acp: Option<&'a str>,
    grant_full_control: Option<&'a str>,
}

impl<'a> PutObjectGrantHeaders<'a> {
    fn first(req: &'a S3Request) -> Self {
        Self {
            grant_read: req.header("x-amz-grant-read"),
            grant_write: req.header("x-amz-grant-write"),
            grant_read_acp: req.header("x-amz-grant-read-acp"),
            grant_write_acp: req.header("x-amz-grant-write-acp"),
            grant_full_control: req.header("x-amz-grant-full-control"),
        }
    }
}

#[derive(Clone, Copy, Default)]
struct PutObjectConditionalHeaders<'a> {
    if_match: Option<&'a str>,
    if_none_match: Option<&'a str>,
}

impl<'a> PutObjectConditionalHeaders<'a> {
    fn for_put(condition: &'a crate::conditional::WriteCondition) -> Self {
        Self {
            if_match: condition.if_match_policy_value(),
            if_none_match: condition.if_none_match_policy_value(),
        }
    }

    fn legacy(req: &'a S3Request) -> Self {
        Self {
            if_match: req.header("if-match").map(if_match_header_entity_tag_value),
            if_none_match: req.header("if-none-match"),
        }
    }
}

#[derive(Clone, Copy, Default)]
struct PutObjectPolicyContextFields<'a> {
    tags: Option<&'a s3_types::TagSet>,
    copy_source: Option<&'a str>,
    metadata_directive: Option<&'a str>,
    canned_acl: Option<&'a str>,
    website_redirect_location: Option<&'a str>,
    managed_encryption: Option<ManagedEncryptionAlgorithm>,
    sse_customer_algorithm: Option<&'a str>,
    grants: PutObjectGrantHeaders<'a>,
    conditions: PutObjectConditionalHeaders<'a>,
}

fn put_object_policy_context_from_request_fields<'a>(
    fields: PutObjectPolicyContextFields<'a>,
) -> crate::coordinator::PutObjectPolicyContext<'a> {
    crate::coordinator::PutObjectPolicyContext::new(
        fields.copy_source,
        fields.metadata_directive,
        fields.canned_acl,
    )
    .with_website_redirect_location(fields.website_redirect_location)
    .with_managed_encryption(fields.managed_encryption)
    .with_sse_customer_algorithm(fields.sse_customer_algorithm)
    .with_request_object_tags(fields.tags)
    .with_acl_grant_headers(
        fields.grants.grant_read,
        fields.grants.grant_write,
        fields.grants.grant_read_acp,
        fields.grants.grant_write_acp,
        fields.grants.grant_full_control,
    )
    .with_if_match(fields.conditions.if_match)
    .with_if_none_match(fields.conditions.if_none_match)
    .with_object_creation_operation(true)
}

fn parse_bucket_ownership(
    value: Option<&str>,
) -> Result<crate::coordinator::BucketObjectOwnership, ServerError> {
    match value {
        None => Ok(crate::coordinator::BucketObjectOwnership::BucketOwnerEnforced),
        Some("BucketOwnerEnforced") => {
            Ok(crate::coordinator::BucketObjectOwnership::BucketOwnerEnforced)
        }
        Some("BucketOwnerPreferred") => {
            Ok(crate::coordinator::BucketObjectOwnership::BucketOwnerPreferred)
        }
        Some("ObjectWriter") => Ok(crate::coordinator::BucketObjectOwnership::ObjectWriter),
        Some(other) => Err(ServerError::InvalidArgument {
            reason: format!("invalid x-amz-object-ownership value: {other}"),
        }),
    }
}

fn parse_bucket_object_lock_enabled(value: Option<&str>) -> Result<bool, ServerError> {
    match value {
        None => Ok(false),
        Some("true") => Ok(true),
        Some("false") => Ok(false),
        Some(other) => Err(ServerError::InvalidArgument {
            reason: format!("invalid x-amz-bucket-object-lock-enabled value: {other}"),
        }),
    }
}

fn parse_confirm_remove_self_bucket_access(value: Option<&str>) -> Result<bool, ServerError> {
    match value {
        None => Ok(false),
        Some("true") => Ok(true),
        Some("false") => Ok(false),
        Some(other) => Err(ServerError::InvalidArgument {
            reason: format!("invalid x-amz-confirm-remove-self-bucket-access value: {other}"),
        }),
    }
}

fn parse_object_lock_headers(req: &S3Request) -> Result<ObjectLockState, ServerError> {
    const MODE_HEADER: &str = "x-amz-object-lock-mode";
    const RETAIN_UNTIL_HEADER: &str = "x-amz-object-lock-retain-until-date";
    const LEGAL_HOLD_HEADER: &str = "x-amz-object-lock-legal-hold";

    for header in [MODE_HEADER, RETAIN_UNTIL_HEADER, LEGAL_HOLD_HEADER] {
        if header_count(req, header) > 1 {
            return Err(ServerError::InvalidRequest {
                reason: format!("duplicate header: {header}"),
            });
        }
    }

    let mode = req
        .header(MODE_HEADER)
        .map(|value| {
            object_lock::mode(value).map_err(|_| ServerError::InvalidArgument {
                reason: format!("invalid {MODE_HEADER} value: {value}"),
            })
        })
        .transpose()?;
    let retain_until = req
        .header(RETAIN_UNTIL_HEADER)
        .map(xml::parse_object_lock_header_timestamp_millis)
        .transpose()?;
    let legal_hold = req
        .header(LEGAL_HOLD_HEADER)
        .map(|value| {
            object_lock::legal_hold(value).map_err(|_| ServerError::InvalidArgument {
                reason: format!("invalid {LEGAL_HOLD_HEADER} value: {value}"),
            })
        })
        .transpose()?
        .unwrap_or(StoredLegalHoldStatus::NotSet);

    let retention = match (mode, retain_until) {
        (None, None) => None,
        (Some(mode), Some(millis)) => {
            Some(ObjectRetention::new(mode, millis).ok_or_else(|| {
                ServerError::InvalidArgument {
                    reason: "invalid x-amz-object-lock-retain-until-date value".to_owned(),
                }
            })?)
        }
        _ => {
            return Err(ServerError::InvalidRequest {
                reason: "Object Lock parameters must be paired. If you specify x-amz-object-lock-mode, you must also specify x-amz-object-lock-retain-until-date, and vice versa.".to_string(),
            });
        }
    };

    Ok(ObjectLockState {
        retention,
        legal_hold,
    })
}

fn parse_bypass_governance_retention(req: &S3Request) -> bool {
    req.header("x-amz-bypass-governance-retention")
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

fn parse_put_object_acl(value: Option<&str>) -> crate::coordinator::PutObjectAcl<'_> {
    match value {
        None => crate::coordinator::PutObjectAcl::None,
        Some("private") => crate::coordinator::PutObjectAcl::Private,
        Some("public-read") => crate::coordinator::PutObjectAcl::PublicRead,
        Some("public-read-write") => crate::coordinator::PutObjectAcl::PublicReadWrite,
        Some("authenticated-read") => crate::coordinator::PutObjectAcl::AuthenticatedRead,
        Some("aws-exec-read") => crate::coordinator::PutObjectAcl::AwsExecRead,
        Some("bucket-owner-read") => crate::coordinator::PutObjectAcl::BucketOwnerRead,
        Some("bucket-owner-full-control") => {
            crate::coordinator::PutObjectAcl::BucketOwnerFullControl
        }
        Some(other) => crate::coordinator::PutObjectAcl::Invalid(other),
    }
}

include!("tests.rs");
