// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Build HTTP responses for S3 operations.

use std::sync::Arc;

use super::contracts::GetChecksumMode;
use crate::coordinator::{
    BucketSummary, CompleteMultipartUploadResult, CopyObjectResult, DeleteObjectResult,
    DeleteObjectsResult, GetBucketAclResult, GetObjectAclResult, GetObjectPartResult,
    GetObjectRangeResult, GetObjectResult, GetSelectionChecksum, HeadObjectPartResult,
    HeadObjectResult, LifecycleAbortHeaders, LifecycleExpirationHeader, ListObjectVersionsResult,
    ListObjectsResult, ListPartsResult, PutObjectResult, ReadHandle, UploadPartCopyResult,
};
use crate::error::{ManagedEncryptionReadHeader, ServerError};
use auth::canonical::uri_encode;
use checksum::{ChecksumAlgorithm, ChecksumType, RawChecksum};
use s3_types::{
    bucket_location_constraint, BucketObjectLockConfig, BucketVersioningState, CanonicalUserId,
    LegalHoldStatus, ObjectLockState, ObjectRetention, VersionId,
};
use server_core::conditional::ConditionalOutcome;
use server_core::metadata_blob::MetadataRead;
use server_core::sse::{SseCustomerResponseHeaders, SSE_CUSTOMER_ALGORITHM};
use server_core::system_metadata::SystemMetadata;
use storage::{EffectiveBucketEncryptionConfig, ManagedEncryptionAlgorithm, UploadId};

use super::xml;

const XML_DECLARATION: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n";
const INVALID_VERSION_MESSAGE: &str = "Invalid version id specified";
const TEST_REQUEST_ID: &str = "request-id";
#[cfg(test)]
const TEST_HOST_ID: &str = "host-id";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WireResponseIds {
    request_id: Arc<str>,
    host_id: Arc<str>,
}

pub(super) struct RenderedRoutingFailure {
    identity: crate::http::router::S3RouteIdentity,
    source: ServerError,
    context: crate::http::ResponseTraceMeta,
    admission: Option<crate::http::HttpRequestAdmission>,
    response: S3Response,
}

impl RenderedRoutingFailure {
    pub(super) fn into_parts(
        self,
    ) -> (
        crate::http::router::S3RouteIdentity,
        ServerError,
        crate::http::ResponseTraceMeta,
        Option<crate::http::HttpRequestAdmission>,
        S3Response,
    ) {
        (
            self.identity,
            self.source,
            self.context,
            self.admission,
            self.response,
        )
    }
}

pub(super) enum CountedBodyEvidence {
    Decoded(crate::http::chunked::DecodedShortfall),
    DecodedOverrun(crate::http::chunked::DecodedOverrun),
    PresignedRaw(crate::http::serve::PresignedRawBodyCounts),
}

impl CountedBodyEvidence {
    fn counts(&self) -> (u64, u64) {
        match self {
            Self::Decoded(evidence) => evidence.counts(),
            Self::DecodedOverrun(evidence) => evidence.counts(),
            Self::PresignedRaw(evidence) => evidence.counts(),
        }
    }
}

impl WireResponseIds {
    #[must_use]
    pub fn new(request_id: impl Into<Arc<str>>, host_id: impl Into<Arc<str>>) -> Self {
        Self {
            request_id: request_id.into(),
            host_id: host_id.into(),
        }
    }

    #[must_use]
    pub fn request_id(&self) -> &str {
        &self.request_id
    }

    #[must_use]
    pub fn host_id(&self) -> &str {
        &self.host_id
    }
}

/// Format a `version_id` for S3 API responses.
/// Null version is displayed as "null".
/// Versioned IDs are displayed as decimal strings.
#[must_use]
pub fn format_version_id(version_id: VersionId) -> String {
    version_id.to_string()
}

fn success_action_redirect_location(
    redirect_url: &str,
    bucket: &str,
    key: &str,
    etag: &str,
) -> Option<String> {
    let (base, fragment) = redirect_url
        .split_once('#')
        .map_or((redirect_url, ""), |(base, fragment)| (base, fragment));

    let mut location =
        String::with_capacity(redirect_url.len() + bucket.len() + key.len() + etag.len() + 32);
    location.push_str(base);

    if base.contains('?') {
        if !base.ends_with('?') && !base.ends_with('&') {
            location.push('&');
        }
    } else {
        location.push('?');
    }

    location.push_str("bucket=");
    location.push_str(&uri_encode(bucket));
    location.push_str("&key=");
    location.push_str(&uri_encode(key));
    location.push_str("&etag=");
    location.push_str(&uri_encode(etag));

    if !fragment.is_empty() {
        location.push('#');
        location.push_str(fragment);
    }

    http::header::HeaderValue::from_str(&location)
        .ok()
        .map(|_| location)
}

/// An HTTP response to send back.
pub struct S3Response {
    pub status_code: u16,
    pub headers: Vec<(String, String)>,
    pub(crate) wire_headers: Vec<(String, Vec<u8>)>,
    pub body: Vec<u8>,
    pub stream: Option<ReadHandle>,
    pub(crate) error_diagnostic: Option<ErrorDiagnostic>,
    pub(crate) include_wire_ids: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ErrorDiagnostic {
    pub status_code: u16,
    pub error_code: &'static str,
    pub cause_label: &'static str,
    pub cause_chain: String,
}

pub struct CreateMultipartUploadResponseContext<'a> {
    pub managed_encryption: Option<ManagedEncryptionAlgorithm>,
    pub checksum_algorithm: Option<ChecksumAlgorithm>,
    pub checksum_type: Option<ChecksumType>,
    pub lifecycle_abort: Option<&'a LifecycleAbortHeaders>,
    pub sse_customer: Option<&'a SseCustomerResponseHeaders>,
}

pub(crate) struct StsAssumeRoleResponse<'a> {
    pub access_key_id: &'a str,
    pub secret_access_key: &'a str,
    pub session_token: &'a str,
    pub expiration_epoch_seconds: u64,
    pub assumed_role_id: &'a str,
    pub assumed_role_arn: &'a str,
}

pub(super) fn client_error_message(err: &ServerError) -> String {
    const INTERNAL_ERROR_MESSAGE: &str = "We encountered an internal error. Please try again.";

    match err {
        ServerError::Execution(error) => super::contracts::legacy_execution_message(error),
        ServerError::BucketNotFound { .. } => "The specified bucket does not exist".to_string(),
        ServerError::BucketAlreadyExists => "bucket already exists".to_string(),
        ServerError::BucketAlreadyOwnedByYou => "bucket already owned by you".to_string(),
        ServerError::InvalidBucketAclWithBlockPublicAccessError => {
            "bucket ACL cannot be public when block public access is enabled".to_string()
        }
        ServerError::BucketNotEmpty => "bucket not empty".to_string(),
        ServerError::ObjectNotFound { .. } | ServerError::DeleteMarkerHit { .. } => {
            "The specified key does not exist.".to_string()
        }
        ServerError::VersionNotFound { .. } => "The specified version does not exist.".to_string(),
        ServerError::Store(_)
        | ServerError::BucketWriteDrain(_)
        | ServerError::BucketSnapshotLoad(_)
        | ServerError::BucketListing(_)
        | ServerError::LifecycleMaintenance(_)
        | ServerError::LifecycleMutation(_)
        | ServerError::ObjectRead(_)
        | ServerError::ObjectMetadataListing(_)
        | ServerError::ObjectMetadataMutation(_)
        | ServerError::StreamUpload(_)
        | ServerError::DirectPut(_)
        | ServerError::MultipartManagement(_)
        | ServerError::MultipartCompletion(_)
        | ServerError::Ec(_)
        | ServerError::MetadataBlobError { .. }
        | ServerError::ObjectRetentionDateOutOfRange
        | ServerError::InternalError { .. }
        | ServerError::IntegrityError { .. }
        | ServerError::IdentityProvider(_)
        | ServerError::Auth(auth::AuthError::IdentityProviderFailure(_))
        | ServerError::Auth(auth::AuthError::SessionTokenKeyRingUnavailable) => {
            INTERNAL_ERROR_MESSAGE.to_string()
        }
        ServerError::Auth(auth::AuthError::MissingAuth)
        | ServerError::Auth(auth::AuthError::AccessDenied)
        | ServerError::AccessDenied
        | ServerError::BlockPublicPolicyAccessDenied { .. } => "Access Denied".to_string(),
        ServerError::ObjectLockProtectedAccessDenied => {
            "Access Denied because object protected by object lock.".to_string()
        }
        ServerError::SseCBlockedAccessDenied {
            requester_principal,
            action,
            resource,
        } => format!(
            "User: {} is not authorized to perform: {} on resource: \"{}\" because this bucket has blocked upload requests that specify Server Side Encryption with Customer provided keys (SSE-C). Please specify a different server-side encryption type.",
            requester_principal, action, resource
        ),
        ServerError::PostPolicyAccessDenied { reason } => reason.clone(),
        ServerError::PostPolicyConditionAccessDenied { expression } => format!(
            "Invalid according to Policy: Policy Condition failed: {}",
            expression.as_str()
        ),
        ServerError::PostObjectNoAccessKeyPresented => {
            "No AWSAccessKey was presented.".to_string()
        }
        ServerError::Auth(auth::AuthError::MalformedAuth) => {
            "malformed Authorization header".to_string()
        }
        ServerError::Auth(auth::AuthError::MalformedAuthComponents) => {
            "The authorization header is malformed; the authorization header requires three components: Credential, SignedHeaders, and Signature.".to_string()
        }
        ServerError::Auth(auth::AuthError::MalformedSignedHeaders) => {
            "The authorization header is malformed; the authorization component \" SignedHeaders=\" is malformed.".to_string()
        }
        ServerError::Auth(auth::AuthError::UnsupportedAuthType) => {
            "unsupported Authorization type".to_string()
        }
        ServerError::Auth(auth::AuthError::MissingQueryParam { .. }) => {
            "Query-string authentication version 4 requires the X-Amz-Algorithm, \
             X-Amz-Credential, X-Amz-Signature, X-Amz-Date, X-Amz-SignedHeaders, \
             and X-Amz-Expires parameters."
                .to_string()
        }
        ServerError::Auth(auth::AuthError::InvalidQueryParam {
            param: "X-Amz-Expires",
        }) => "X-Amz-Expires must be less than a week (in seconds); that is, the \
               given X-Amz-Expires must be less than 604800 seconds"
            .to_string(),
        ServerError::Auth(auth::AuthError::InvalidQueryParam { param }) => {
            format!("invalid query auth parameter: {param}")
        }
        ServerError::Auth(auth::AuthError::InvalidQueryCredentialRegion {
            provided_region,
            expected_region,
            ..
        }) => format!(
            "Error parsing the X-Amz-Credential parameter; the region '{provided_region}' is wrong; expecting '{expected_region}'"
        ),
        ServerError::Auth(auth::AuthError::InvalidQueryCredentialService {
            provided_service,
            expected_service,
            ..
        }) => format!(
            "Error parsing the X-Amz-Credential parameter; incorrect service \"{provided_service}\". This endpoint belongs to \"{expected_service}\"."
        ),
        ServerError::Auth(auth::AuthError::InvalidHeaderCredentialRegion {
            provided_region,
            expected_region,
        }) => format!(
            "The authorization header is malformed; the region '{provided_region}' is wrong; expecting '{expected_region}'"
        ),
        ServerError::Auth(auth::AuthError::InvalidHeaderCredentialService {
            provided_service,
            expected_service,
        }) => format!(
            "The authorization header is malformed; incorrect service \"{provided_service}\". This endpoint belongs to \"{expected_service}\"."
        ),
        ServerError::Auth(auth::AuthError::InvalidCredentialScope { param }) => {
            format!("invalid credential scope: {param}")
        }
        ServerError::Auth(auth::AuthError::InvalidCredentialScopeRegion {
            provided_region,
            expected_region,
            ..
        }) => format!("the region '{provided_region}' is wrong; expecting '{expected_region}'"),
        ServerError::Auth(auth::AuthError::InvalidCredentialScopeService {
            provided_service,
            expected_service,
            ..
        }) => format!(
            "incorrect service \"{provided_service}\". This endpoint belongs to \"{expected_service}\"."
        ),
        ServerError::Auth(auth::AuthError::UnknownAccessKey { .. }) => {
            "The AWS Access Key Id you provided does not exist in our records.".to_string()
        }
        ServerError::Auth(auth::AuthError::DuplicateAuthorizationHeader) => {
            "A header you provided implies functionality that is not implemented".to_string()
        }
        ServerError::Auth(auth::AuthError::MultipleAuthMechanisms { .. }) => {
            "Only one auth mechanism allowed; only the X-Amz-Algorithm query parameter, Signature query string parameter or the Authorization header should be specified".to_string()
        }
        ServerError::Auth(auth::AuthError::SignatureMismatch { .. }) => {
            "The request signature we calculated does not match the signature you \
             provided. Check your key and signing method."
                .to_string()
        }
        ServerError::Auth(auth::AuthError::UnexpectedSecurityToken { .. }) => {
            "The provided token is malformed or otherwise invalid.".to_string()
        }
        ServerError::Auth(auth::AuthError::ExpiredToken) => "token expired".to_string(),
        ServerError::Auth(auth::AuthError::ExpiredSessionToken { .. }) => {
            "The provided token has expired.".to_string()
        }
        ServerError::Auth(auth::AuthError::MissingSignedHeader { header }) => {
            format!("missing required signed header: {header}")
        }
        ServerError::Auth(auth::AuthError::RequestExpired) => {
            "request timestamp is too far from server time".to_string()
        }
        ServerError::Auth(auth::AuthError::PresignedRequestExpired { .. }) => {
            "Request has expired".to_string()
        }
        ServerError::Auth(auth::AuthError::RequestNotYetValid { .. }) => {
            "Request is not yet valid".to_string()
        }
        ServerError::Auth(auth::AuthError::UnsignedHeaders { .. }) => {
            "There were headers present in the request which were not signed".to_string()
        }
        ServerError::WrongRegion {
            provided_region,
            expected_region,
            ..
        } => format!(
            "The authorization header is malformed; the region '{provided_region}' is wrong; expecting '{expected_region}'"
        ),
        ServerError::WriteObjectLockHeader(server_core::error::WriteObjectLockError::DurationOverflow) => INTERNAL_ERROR_MESSAGE.into(),
        ServerError::WriteObjectLockHeader(error) => error.to_string(),
        ServerError::WriteObjectLockRequiresChecksum => err.to_string(),
        ServerError::WriteObjectLockNotConfigured => "Bucket is missing Object Lock Configuration".into(),
        ServerError::InvalidRequest { reason }
        | ServerError::InvalidRequestHostId { reason }
        | ServerError::BadRequest { reason }
        | ServerError::InvalidArgument { reason }
        | ServerError::InvalidArgumentValue { reason, .. }
        | ServerError::InvalidRedirectLocation { reason }
        | ServerError::InvalidURI { reason }
        | ServerError::InvalidBucketName { reason }
        | ServerError::MalformedPolicy { reason, .. }
        | ServerError::InvalidPolicyDocument { reason }
        | ServerError::MalformedPOSTRequest { reason }
        | ServerError::MalformedChunkedBody { reason }
        | ServerError::InvalidTag { reason, .. } => reason.clone(),
        ServerError::MissingRequestBodyError => "Request Body is empty".to_string(),
        ServerError::InvalidUploadPartNumber { .. }
        | ServerError::InvalidUploadPartCopyNumber { .. } => {
            "Part number must be an integer between 1 and 10000, inclusive".to_string()
        }
        ServerError::UploadPartMissingUploadId | ServerError::UploadPartCopyMissingUploadId => {
            "This operation does not accept partNumber without uploadId".to_string()
        }
        ServerError::InvalidManagedEncryptionReadHeader { header } => {
            managed_encryption_read_header_details(ReadHeaderFormat::Standard, header).message.to_string()
        }
        ServerError::InvalidVersionId { .. } => INVALID_VERSION_MESSAGE.to_string(),
        ServerError::MalformedXML { .. } => {
            "The XML you provided was not well-formed or did not validate against \
             our published schema"
                .to_string()
        }
        ServerError::InvalidStorageClass => err.to_string(),
        ServerError::GetSelection(error) => error.to_string(),
        ServerError::PutTags(error) => error.to_string(),
        ServerError::InvalidTaggingHeader { .. } => server_core::error::PutTagError::InvalidHeader.to_string(),
        ServerError::DeleteObjectsKeyTooLong { .. } => "Your key is too long".to_string(),
        ServerError::MalformedXMLNoDecl { .. } => {
            "The XML you provided was not well-formed or did not validate against \
             our published schema"
                .to_string()
        }
        ServerError::DuplicateChecksumHeader { .. } => "Only one value may be specified.".to_string(),
        ServerError::UnexpectedContent => "This request does not support content".to_string(),
        ServerError::KeyTooLongError {
            size,
            max_size_allowed,
        } => format!("key too long: {size} bytes (max {max_size_allowed})"),
        ServerError::InvalidBucketNamespace { reason, .. } => reason.clone(),
        ServerError::MissingNamespaceHeader => "The requested bucket is an account-regional namespace bucket, but your request is missing the required x-amz-bucket-namespace header.".to_string(),
        ServerError::AccountRegionalNamespaceHeaderRequiresSuffix { .. } => "The requested bucket name did not include the account-regional namespace suffix, but the provided x-amz-bucket-namespace header value is account-regional. Specify -[accountId]-[region]-an as the bucket name suffix to create a bucket in your account-regional namespace, or remove the header.".to_string(),
        ServerError::GlobalNamespaceHeaderRejectedForAccountRegionalBucket { .. } => "The requested bucket is an account-regional namespace bucket, but the provided x-amz-bucket-namespace header value is global. If you want to create an account-regional namespace bucket, set your x-amz-bucket-namespace header to account-regional.".to_string(),
        ServerError::ObjectTooLarge { size, max } => {
            format!("object too large: {size} bytes (max {max})")
        }
        ServerError::MetadataTooLarge | ServerError::MetadataTooLargeDetailed { .. } => {
            "Your metadata headers exceed the maximum allowed metadata size".to_string()
        }
        ServerError::RequestHeaderSectionTooLarge => {
            "Your request header section exceeds the maximum allowed size.".to_string()
        }
        ServerError::MaxMessageLengthExceeded { .. } => "Your request was too big.".to_string(),
        ServerError::MethodNotAllowed => "method not allowed".to_string(),
        ServerError::GetDeleteMarkerMethodNotAllowed | ServerError::PutMultipartUploadMethodNotAllowed => {
            "The specified method is not allowed against this resource.".to_string()
        }
        ServerError::HeadDeleteMarkerMethodNotAllowed { .. } => {
            "head on delete marker version not allowed".to_string()
        }
        ServerError::InvalidRange { .. } => "invalid range".to_string(),
        ServerError::InvalidPartNumber { .. } => {
            "The requested partnumber is not satisfiable".to_string()
        }
        ServerError::PreconditionFailed { .. } => {
            "At least one of the pre-conditions you specified did not hold".to_string()
        }
        ServerError::ConditionalRequestConflict { .. } => {
            "The conditional request cannot succeed due to a conflicting operation against this resource."
                .to_string()
        }
        ServerError::NotModified { .. } => "not modified".to_string(),
        ServerError::EvaluatedCondition(evaluation) => match evaluation.outcome() {
            ConditionalOutcome::MissingWriteSubject { .. } => "The specified key does not exist.".to_string(),
            ConditionalOutcome::PreconditionFailed(_) => "At least one of the pre-conditions you specified did not hold".to_string(),
            ConditionalOutcome::NotModified { .. } => "not modified".to_string(),
        },
        ServerError::SlowDown => "Please reduce your request rate.".to_string(),
        ServerError::BadDigest => "bad digest".to_string(),
        ServerError::ContentMd5Mismatch => {
            "The Content-MD5 you specified did not match what we received.".to_string()
        }
        ServerError::ChecksumDigestMismatch { algorithm } => {
            format!("The {algorithm} you specified did not match the calculated checksum.")
        }
        ServerError::InvalidDigest => "invalid digest".to_string(),
        ServerError::InvalidSseCustomerKeyMd5 => {
            "The calculated MD5 hash of the key did not match the hash that was provided."
                .to_string()
        }
        ServerError::MissingSseCustomerAlgorithm => {
            "Requests specifying Server Side Encryption with Customer provided keys must provide a valid encryption algorithm."
                .to_string()
        }
        ServerError::MissingSseCustomerKey => {
            "Requests specifying Server Side Encryption with Customer provided keys must provide an appropriate secret key."
                .to_string()
        }
        ServerError::MissingSseCustomerKeyMd5 => {
            "Requests specifying Server Side Encryption with Customer provided keys must provide the client calculated MD5 of the secret key."
                .to_string()
        }
        ServerError::InvalidEncryptionAlgorithmError { .. } => {
            "The Encryption request you specified is not valid. Supported value: AES256."
                .to_string()
        }
        ServerError::InvalidChunkSize { min_size, .. } => {
            format!("Only the last chunk is allowed to have a size less than {min_size} bytes")
        }
        ServerError::NoSuchCorsConfiguration { .. } => "no CORS configuration".to_string(),
        ServerError::NoSuchTagSet { .. } => "no such tag set".to_string(),
        ServerError::NoSuchPublicAccessBlockConfiguration { .. } => {
            "The public access block configuration was not found".to_string()
        }
        ServerError::NoSuchBucketPolicy { .. } => "The bucket policy does not exist".to_string(),
        ServerError::NoSuchLifecycleConfiguration { .. } => {
            "The lifecycle configuration does not exist".to_string()
        }
        ServerError::OwnershipControlsNotFound { .. } => {
            "ownership controls not found".to_string()
        }
        ServerError::ObjectLockConfigurationNotFound { .. } => {
            "Object Lock configuration does not exist for this bucket".to_string()
        }
        ServerError::ServerSideEncryptionConfigurationNotFound { .. } => {
            "The server-side encryption configuration was not found".to_string()
        }
        ServerError::InvalidBucketState => {
            "bucket is in an invalid state for this operation".to_string()
        }
        ServerError::OperationAborted => {
            "A conflicting conditional operation is currently in progress against this resource. Please try again.".to_string()
        }
        ServerError::AccessControlListNotSupported => {
            "ACLs are not supported for this bucket".to_string()
        }
        ServerError::InvalidBucketAclWithObjectOwnership => {
            "invalid bucket ACL with object ownership".to_string()
        }
        ServerError::AnonymousApiAccessDenied => {
            "Anonymous users cannot invoke this API. Please authenticate.".to_string()
        }
        ServerError::NoSuchUpload { .. } => {
            "The specified upload does not exist. The upload ID may be invalid, or the upload may have been aborted or completed.".to_string()
        }
        ServerError::InvalidPart { part_number } => format!("invalid part: part {part_number}"),
        ServerError::InvalidPartOrder => "invalid part order".to_string(),
        ServerError::EntityTooSmall {
            part_number,
            size,
            min,
        } => format!("entity too small: part {part_number} is {size} bytes (min {min})"),
        ServerError::CompleteMultipartMissingPartChecksum {
            algorithm,
            part_number,
        } => format!(
            "The upload was created using a {algorithm} checksum. The complete request must include the checksum for each part. It was missing for part {part_number} in the request."
        ),
        ServerError::CompleteMultipartChecksumHeaderInvalid { header_name } => {
            format!("Value for {header_name} header is invalid.")
        }
        ServerError::CompleteMultipartTooManyParts => {
            "The CompleteMultipartUpload reqeust contains for than 10000 parts.".to_string()
        }
        ServerError::CompleteMultipartEmptyIfMatch => {
            "The value provided for the If-Match query parameter cannot be empty for this API."
                .to_string()
        }
        ServerError::DeleteObjectEmptyIfMatch => {
            "The value provided for the If-Match query parameter cannot be empty for this API."
                .to_string()
        }
        ServerError::CompleteMultipartIfNoneMatchNotImplemented => {
            "A header you provided implies functionality that is not implemented".to_string()
        }
        ServerError::CompleteMultipartExpectedSizeHeaderInvalid { value } => {
            format!("Value for x-amz-mp-object-size header is invalid: '{value}'")
        }
        ServerError::UploadPartCopyInvalidRange {
            source_size, ..
        } => {
            format!("Range specified is not valid for source object of size: {source_size}")
        }
        ServerError::UploadPartCopyPreconditionFailed { .. } => {
            "At least one of the pre-conditions you specified did not hold".to_string()
        }
        ServerError::WriteEncryptionUnavailable(provider) => provider.to_string(),
        ServerError::GetEncryption(error) => error.to_string(),
        ServerError::DuplicateEncryptionAlgorithm => err.to_string(),
        ServerError::NotImplemented { feature } => feature.clone(),
        ServerError::HeaderNotImplemented { .. } => {
            "A header you provided implies functionality that is not implemented".to_string()
        }
        ServerError::QueryParameterNotImplemented { .. } => {
            "A query parameter you provided implies functionality that is not implemented"
                .to_string()
        }
        ServerError::XAmzContentSHA256Mismatch { .. }
        | ServerError::PresignedStreamingContentSHA256Mismatch { .. } => {
            "The provided 'x-amz-content-sha256' header does not match what was computed."
                .to_string()
        }
        ServerError::IllegalVersioningConfiguration { reason } => reason.clone(),
        ServerError::MalformedTrailerError { .. } => {
            "The request contained trailing data that was not well-formed or did \
             not conform to our published schema."
                .to_string()
        }
        ServerError::IncompleteBody => "The request body terminated unexpectedly".to_string(),
        ServerError::MissingContentLength => {
            "You must provide the Content-Length HTTP header.".to_string()
        }
        ServerError::UnsupportedStreamingToken { .. }
        | ServerError::PostObjectHeaderAuthUnsupported => {
            "x-amz-content-sha256 must be UNSIGNED-PAYLOAD, \
             STREAMING-UNSIGNED-PAYLOAD-TRAILER, STREAMING-AWS4-HMAC-SHA256-PAYLOAD, \
             STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER, \
             STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD, \
             STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD-TRAILER or a valid sha256 value."
                .to_string()
        }
    }
}

struct ManagedEncryptionReadHeaderDetails<'a> {
    message: &'static str,
    argument_name: &'static str,
    argument_value: Option<&'a str>,
    xml_declaration: bool,
}

fn managed_encryption_read_header_details(
    context: ReadHeaderFormat,
    header: &ManagedEncryptionReadHeader,
) -> ManagedEncryptionReadHeaderDetails<'_> {
    use ReadHeaderFormat::{Multipart, Standard};
    match header {
        ManagedEncryptionReadHeader::ServerSideEncryption { value } => ManagedEncryptionReadHeaderDetails {
            message: "x-amz-server-side-encryption header is not supported for this operation.",
            argument_name: "x-amz-server-side-encryption",
            argument_value: Some(value),
            xml_declaration: context != Multipart,
        },
        ManagedEncryptionReadHeader::KmsKeyId { value } if context == Standard => ManagedEncryptionReadHeaderDetails {
            message: "x-amz-server-side-encryption-aws-kms-key-id header is not supported for this operation.",
            argument_name: "x-amz-server-side-encryption-aws-kms-key-id",
            argument_value: Some(value),
            xml_declaration: true,
        },
        ManagedEncryptionReadHeader::KmsKeyId { .. } => ManagedEncryptionReadHeaderDetails {
            message: "Server Side Encryption with AWS KMS managed key requires HTTP header x-amz-server-side-encryption : aws:kms",
            argument_name: "x-amz-server-side-encryption",
            argument_value: None,
            xml_declaration: false,
        },
    }
}

#[derive(PartialEq, Eq)]
enum ReadHeaderFormat {
    Standard,
    ObjectAttributes,
    Multipart,
}

enum VersionErrorFormat {
    Object,
    Marker,
    CopyObject,
    UploadPartCopy,
}

/// Legacy XML rendering retains the error formats and IDs of one routed request.
///
/// ```
/// use server_http::http::{response::{LegacyErrorXml, S3Response}, router::LegacyRoute};
/// use server_core::error::ManagedEncryptionReadHeader;
/// fn render(route: &LegacyRoute<'_>, header: ManagedEncryptionReadHeader) -> S3Response {
///     LegacyErrorXml::for_route(route).read_header(header)
/// }
/// ```
///
/// The ordinary GET handler receives a `BufferedObject`. It cannot use that
/// route to select legacy XML, even with a valid header diagnostic.
///
/// ```compile_fail,E0308
/// use server_http::http::{response::{LegacyErrorXml, S3Response}, router::BufferedObject};
/// use server_core::error::ManagedEncryptionReadHeader;
/// fn substitute(get: BufferedObject<'_>, header: ManagedEncryptionReadHeader) -> S3Response {
///     LegacyErrorXml::for_route(&get).read_header(header)
/// }
/// ```
///
/// The handler cannot choose the multipart format directly either.
///
/// ```compile_fail,E0599
/// use server_http::http::response::{LegacyErrorXml, S3Response};
/// use server_core::error::ManagedEncryptionReadHeader;
/// fn substitute(header: ManagedEncryptionReadHeader) -> S3Response {
///     LegacyErrorXml::Multipart.read_header(header)
/// }
/// ```
///
/// A GET handler cannot select a copy-source or listing error document.
///
/// ```compile_fail,E0308
/// use server_http::http::{response::{LegacyErrorXml, S3Response}, router::BufferedObject};
/// fn substitute(get: BufferedObject<'_>, value: String) -> S3Response {
///     LegacyErrorXml::for_route(&get).invalid_version(value)
/// }
/// ```
pub struct LegacyErrorXml<'a> {
    format: ReadHeaderFormat,
    version: VersionErrorFormat,
    wire_ids: &'a WireResponseIds,
}

impl<'a> LegacyErrorXml<'a> {
    #[must_use]
    pub fn for_route(route: &super::router::LegacyRoute<'a>) -> Self {
        use super::LegacyOperation;
        use ReadHeaderFormat::{Multipart, ObjectAttributes, Standard};
        use VersionErrorFormat::{CopyObject, Marker, Object, UploadPartCopy};
        let (request, operation) = route.parts();
        let (format, version) = match operation.s3() {
            Some(LegacyOperation::GetObjectAttributes { .. }) => (ObjectAttributes, Object),
            Some(LegacyOperation::ListObjectVersions { .. }) => (Standard, Marker),
            Some(LegacyOperation::CopyObject { .. }) => (Standard, CopyObject),
            Some(LegacyOperation::UploadPart { .. }) => (Multipart, UploadPartCopy),
            Some(LegacyOperation::CompleteMultipartUpload { .. }) => (Multipart, Object),
            _ => (Standard, Object),
        };
        Self {
            format,
            version,
            wire_ids: &request.context().wire_ids,
        }
    }

    #[must_use]
    pub fn invalid_version(self, argument_value: String) -> S3Response {
        let (prefix, name) = match self.version {
            VersionErrorFormat::Object => (XML_DECLARATION, "versionId"),
            VersionErrorFormat::Marker => (XML_DECLARATION, "version-id-marker"),
            VersionErrorFormat::UploadPartCopy => ("", "x-amz-copy-source"),
            VersionErrorFormat::CopyObject => {
                // CopyObject suppresses the rejected value and changes the error code.
                const CODE: &str = "InvalidRequest";
                return S3Response::new(400)
                    .chunked_xml_body(format!(
                        "<Error><Code>{CODE}</Code><Message>Invalid Request</Message>\
                         <RequestId>{}</RequestId><HostId>{}</HostId></Error>",
                        xml::xml_escape(self.wire_ids.request_id()),
                        xml::xml_escape(self.wire_ids.host_id()),
                    ))
                    .with_error_code_and_cause(
                        CODE,
                        &ServerError::InvalidVersionId { argument_value },
                    );
            }
        };
        S3Response::invalid_version(prefix, name, &argument_value, self.wire_ids)
            .with_error_diagnostic(&ServerError::InvalidVersionId { argument_value })
    }

    #[must_use]
    pub fn read_header(self, header: ManagedEncryptionReadHeader) -> S3Response {
        let Self {
            format, wire_ids, ..
        } = self;
        let details = managed_encryption_read_header_details(format, &header);
        let body = xml::text_argument_error_xml(
            details.message,
            details.argument_name,
            details.argument_value,
            wire_ids.request_id(),
            wire_ids.host_id(),
            details.xml_declaration,
        );
        S3Response::new(400)
            .chunked_xml_body(body)
            .with_error_diagnostic(&ServerError::InvalidManagedEncryptionReadHeader { header })
    }
}

fn current_request_id() -> String {
    TEST_REQUEST_ID.to_string()
}

impl S3Response {
    pub(crate) fn sts_assume_role(
        result: &StsAssumeRoleResponse<'_>,
        wire_ids: &WireResponseIds,
    ) -> Self {
        let body = format!(
            "<AssumeRoleResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\">\n  \
             <AssumeRoleResult>\n    <AssumedRoleUser>\n      \
             <AssumedRoleId>{}</AssumedRoleId>\n      <Arn>{}</Arn>\n    \
             </AssumedRoleUser>\n    <Credentials>\n      <AccessKeyId>{}</AccessKeyId>\n      \
             <SecretAccessKey>{}</SecretAccessKey>\n      <SessionToken>{}</SessionToken>\n      \
             <Expiration>{}</Expiration>\n    </Credentials>\n  </AssumeRoleResult>\n  \
             <ResponseMetadata>\n    <RequestId>{}</RequestId>\n  \
             </ResponseMetadata>\n</AssumeRoleResponse>\n",
            xml::xml_escape_text(result.assumed_role_id),
            xml::xml_escape_text(result.assumed_role_arn),
            xml::xml_escape_text(result.access_key_id),
            xml::xml_escape_text(result.secret_access_key),
            xml::xml_escape_text(result.session_token),
            xml::format_timestamp(result.expiration_epoch_seconds.saturating_mul(1_000)),
            xml::xml_escape_text(wire_ids.request_id()),
        );
        let mut response = Self::new(200)
            .header("Content-Type", "text/xml")
            .header("x-amzn-requestid", wire_ids.request_id())
            .header("x-amz-sts-extended-request-id", wire_ids.host_id())
            .fixed_body(body.into_bytes());
        response.include_wire_ids = false;
        response
    }

    pub(crate) fn sts_error(
        status: u16,
        code: &str,
        message: &str,
        wire_ids: &WireResponseIds,
    ) -> Self {
        let body = format!(
            "<ErrorResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\">\n  \
             <Error>\n    <Type>Sender</Type>\n    <Code>{}</Code>\n    \
             <Message>{}</Message>\n  </Error>\n  <RequestId>{}</RequestId>\n\
             </ErrorResponse>\n",
            xml::xml_escape_text(code),
            xml::xml_escape_text(message),
            xml::xml_escape_text(wire_ids.request_id()),
        );
        let mut response = Self::new(status)
            .header("Content-Type", "text/xml")
            .header("x-amzn-requestid", wire_ids.request_id())
            .header("x-amz-sts-extended-request-id", wire_ids.host_id())
            .fixed_body(body.into_bytes());
        response.include_wire_ids = false;
        response
    }

    pub(super) fn encryption_header_error(
        error: &super::encryption::HeaderRejection,
        ids: &WireResponseIds,
    ) -> Self {
        use super::encryption::HeaderDocument;
        let source = error.source();
        let message = client_error_message(source);
        let xml = match error.document() {
            HeaderDocument::Customer => return Self::error_with_ids(source, "", ids),
            HeaderDocument::DuplicateAlgorithm { name, value } => {
                xml::encryption_algorithm_error_xml(
                    &message,
                    name,
                    value,
                    ids.request_id(),
                    ids.host_id(),
                )
            }
            HeaderDocument::Argument { name, value } => xml::text_argument_error_xml(
                &message,
                name,
                value.as_deref(),
                ids.request_id(),
                ids.host_id(),
                true,
            ),
        };
        Self::new(400)
            .chunked_xml_body(xml)
            .with_error_diagnostic(source)
    }

    fn payload_hash_mismatch(
        err: &ServerError,
        client_hash: &str,
        server_hash: &str,
        ids: &WireResponseIds,
    ) -> Self {
        let body = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <Error>\
             <Code>XAmzContentSHA256Mismatch</Code>\
             <Message>{}</Message>\
             <ClientComputedContentSHA256>{}</ClientComputedContentSHA256>\
             <S3ComputedContentSHA256>{}</S3ComputedContentSHA256>\
             <RequestId>{}</RequestId>\
             <HostId>{}</HostId>\
             </Error>",
            xml::xml_escape(&client_error_message(err)),
            xml::xml_escape(client_hash),
            xml::xml_escape(server_hash),
            xml::xml_escape(ids.request_id()),
            xml::xml_escape(ids.host_id()),
        );
        Self::new(400).chunked_xml_body(body)
    }

    pub(super) fn streaming_mode_too_large(
        proposed: u64,
        max: u64,
        source: &ServerError,
        ids: &WireResponseIds,
    ) -> Self {
        let body = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <Error><Code>EntityTooLarge</Code>\
             <Message>Your proposed upload exceeds the maximum allowed size</Message>\
             <ProposedSize>{proposed}</ProposedSize><MaxSizeAllowed>{max}</MaxSizeAllowed>\
             <RequestId>{}</RequestId><HostId>{}</HostId></Error>",
            xml::xml_escape(ids.request_id()),
            xml::xml_escape(ids.host_id()),
        );
        Self::new(400)
            .chunked_xml_body(body)
            .with_error_diagnostic(source)
    }

    /// Wire shape shared by decoded-byte and presigned raw-byte shortfalls.
    pub(super) fn counted_incomplete_body(
        evidence: CountedBodyEvidence,
        ids: &WireResponseIds,
    ) -> Self {
        let (expected, provided) = evidence.counts();
        let body = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <Error><Code>IncompleteBody</Code>\
             <Message>You did not provide the number of bytes specified by the Content-Length HTTP header</Message>\
             <NumberBytesExpected>{expected}</NumberBytesExpected>\
             <NumberBytesProvided>{provided}</NumberBytesProvided>\
             <RequestId>{}</RequestId><HostId>{}</HostId></Error>",
            xml::xml_escape(ids.request_id()),
            xml::xml_escape(ids.host_id()),
        );
        Self::new(400)
            .chunked_xml_body(body)
            .with_error_diagnostic(&ServerError::IncompleteBody)
    }

    /// AWS reports malformed aws-chunked framing as a count-free body
    /// termination while diagnostics retain the decoder's specific cause.
    pub(super) fn malformed_chunked_body(source: &ServerError, ids: &WireResponseIds) -> Self {
        let body = xml::error_xml_with_host_id(
            "IncompleteBody",
            "The request body terminated unexpectedly",
            ids.request_id(),
            ids.host_id(),
        );
        Self::new(400)
            .chunked_xml_body(body)
            .with_error_code_and_cause("IncompleteBody", source)
    }

    pub(super) fn trailer_chunk_overrun(
        _evidence: crate::http::chunked::DecodedTrailerOverrun,
        source: &ServerError,
        ids: &WireResponseIds,
    ) -> Self {
        let body = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <Error><Code>InvalidRequest</Code>\
             <Message>{}</Message>\
             <RequestId>{}</RequestId><HostId>{}</HostId></Error>",
            crate::http::chunked::TRAILER_CHUNK_OVERRUN_MESSAGE,
            xml::xml_escape(ids.request_id()),
            xml::xml_escape(ids.host_id()),
        );
        Self::new(400)
            .chunked_xml_body(body)
            .with_error_diagnostic(source)
    }

    pub(super) fn put_checksum_error(rejection: &super::contracts::ChecksumRejection) -> Self {
        use super::contracts::DigestFields;
        let ids = rejection.ids();
        let source = rejection.source();
        if let ServerError::XAmzContentSHA256Mismatch {
            client_hash,
            server_hash,
        } = source.as_ref()
        {
            return Self::payload_hash_mismatch(source, client_hash, server_hash, ids)
                .with_error_diagnostic(source);
        }
        let (code, message, fields) = match rejection.fields() {
            DigestFields::Invalid(value) => (
                "InvalidDigest",
                "The Content-MD5 you specified was invalid.",
                format!("<Content-MD5>{}</Content-MD5>", xml::xml_escape_text(value)),
            ),
            DigestFields::Mismatch { expected, actual } => (
                "BadDigest",
                "The Content-MD5 you specified did not match what we received.",
                format!(
                    "<CalculatedDigest>{actual}</CalculatedDigest>\
                     <ExpectedDigest>{expected}</ExpectedDigest>"
                ),
            ),
            DigestFields::None => return Self::error_with_ids(source, "", ids),
        };
        let request_id = xml::xml_escape(ids.request_id());
        let host_id = xml::xml_escape(ids.host_id());
        Self::new(400).chunked_xml_body(format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code><Message>{message}</Message>{fields}<RequestId>{request_id}</RequestId><HostId>{host_id}</HostId></Error>"
        )).with_error_diagnostic(source)
    }

    pub(super) fn get_lookup_error(
        failure: crate::coordinator::GetLookupFailure,
        ids: &WireResponseIds,
    ) -> (ServerError, Self) {
        use crate::coordinator::GetLookupOutcome::*;
        let (request, host) = (ids.request_id(), ids.host_id());
        let response = match failure.outcome() {
            MissingKey { key, .. } => {
                Self::new(404).chunked_xml_body(xml::no_such_key_error_xml(key, request, host))
            }
            MissingVersion {
                key, version_id, ..
            } => Self::new(404).chunked_xml_body(xml::no_such_version_error_xml(
                key,
                *version_id,
                request,
                host,
            )),
            CurrentMarker {
                key, version_id, ..
            } => Self::new(404)
                .header("x-amz-delete-marker", "true")
                .header("x-amz-version-id", &format_version_id(*version_id))
                .chunked_xml_body(xml::no_such_key_error_xml(key, request, host)),
            MarkerVersion {
                version_id,
                last_modified,
            } => Self::delete_marker_method_not_allowed(*version_id, *last_modified)
                .chunked_xml_body(xml::get_delete_marker_error_xml(request, host)),
            Denied(denial) => return Self::get_listing_denied(denial, ids),
            LiveDenied => return Self::get_access_denied("Access Denied", ids),
            ExplicitObjectDeny {
                principal,
                action,
                bucket,
                key,
            } => {
                return Self::get_explicit_deny(principal, action, &format!("{bucket}/{key}"), ids);
            }
        };
        let source = ServerError::from(failure);
        let response = response.with_error_diagnostic(&source);
        (source, response)
    }

    pub(super) fn get_listing_denied(
        denial: &crate::coordinator::GetListingDenial,
        ids: &WireResponseIds,
    ) -> (ServerError, Self) {
        use crate::coordinator::GetListingDenial::*;
        match denial {
            Hidden => Self::get_access_denied("Access Denied", ids),
            Explicit {
                principal,
                bucket,
                action,
                ..
            } => Self::get_explicit_deny(principal, action, bucket, ids),
        }
    }

    fn get_explicit_deny(
        principal: &str,
        action: &str,
        resource: &str,
        ids: &WireResponseIds,
    ) -> (ServerError, Self) {
        let message = format!(
            "User: {principal} is not authorized to perform: {action} on resource: \
             \"arn:aws:s3:::{resource}\" with an explicit deny in a resource-based policy"
        );
        Self::get_access_denied(&message, ids)
    }

    fn get_access_denied(message: &str, ids: &WireResponseIds) -> (ServerError, Self) {
        let source = ServerError::AccessDenied;
        let response = Self::new(403)
            .chunked_xml_body(xml::get_access_denied_xml(
                message,
                ids.request_id(),
                ids.host_id(),
            ))
            .with_error_diagnostic(&source);
        (source, response)
    }

    pub(super) fn get_selection_error(
        rejection: super::contracts::GetSelectionRejection,
        ids: &WireResponseIds,
    ) -> (ServerError, Self) {
        use super::contracts::{ChecksumModeError, GetSelectionRejection as E};
        let source = ServerError::GetSelection(rejection.kind());
        let (request, host) = (ids.request_id(), ids.host_id());
        let message = client_error_message(&source);
        let argument = |parameter, value: &str| {
            xml::query_argument_error_xml(&message, parameter, value, request, host)
        };
        let body = match rejection {
            E::PartNumber(value) => argument("partNumber", &value),
            E::OverrideEncoding { parameter, value } => argument(parameter, &value),
            E::ChecksumMode(ChecksumModeError::Duplicate(value)) => xml::text_argument_error_xml(
                &message,
                "x-amz-checksum-mode",
                Some(&value),
                request,
                host,
                true,
            ),
            E::RangeWithPart
            | E::AnonymousOverride
            | E::ChecksumMode(ChecksumModeError::Invalid) => {
                xml::error_xml_with_host_id(source.s3_error_code(), &message, request, host)
            }
            E::ExpectedOwner(value) => xml::error_xml_with_host_id(
                source.s3_error_code(),
                &format!("{message} [{value}]"),
                request,
                host,
            ),
        };
        let response = Self::new(source.http_status())
            .chunked_xml_body(body)
            .with_error_diagnostic(&source);
        (source, response)
    }

    pub(super) fn put_acl_error(rejection: &super::contracts::AclRejection) -> Self {
        use super::contracts::PutAclError as E;
        let ids = rejection.ids();
        let source = rejection.source();
        let (request, host) = (ids.request_id(), ids.host_id());
        let argument = |message: &str, name: &str, value: &str| {
            xml::text_argument_error_xml(message, name, Some(value), request, host, true)
        };
        let message = client_error_message(source);
        let body = match rejection.error() {
            E::InvalidCanned(value) => argument("", "x-amz-acl", value),
            E::Mixed => xml::error_xml_with_host_id("InvalidRequest", &message, request, host),
            E::Format { header, value } | E::TooManyGrants { header, value } => {
                argument(&message, header, value)
            }
            E::InvalidId(value) => argument(&message, "id", value),
            E::InvalidUri(value) => argument(&message, "uri", value),
            E::Email => xml::put_acl_method_not_allowed_error_xml(request, host),
        };
        Self::new(source.http_status())
            .chunked_xml_body(body)
            .with_error_diagnostic(source)
    }

    pub(super) fn put_metadata_error(rejection: &super::contracts::MetadataRejection) -> Self {
        use super::contracts::PutMetadataError as E;
        use super::WriteSizeError as Size;
        use server_core::metadata_blob::UserMetadataError;
        use server_core::system_metadata::ContentHeaderError;
        let ids = rejection.ids();
        let source = rejection.source();
        let (request, host) = (ids.request_id(), ids.host_id());
        let body = match rejection.error() {
            E::Size(Size::Section) => xml::request_header_section_too_large_error_xml(
                super::MAX_WRITE_REQUEST_HEADER_SECTION_SIZE,
                request,
                host,
            ),
            E::Size(Size::User(size)) => xml::metadata_too_large_error_xml(
                *size,
                super::USER_METADATA_SIZE_LIMIT,
                request,
                host,
            ),
            E::Size(Size::System(size)) => xml::metadata_too_large_error_xml(
                *size,
                super::SYSTEM_METADATA_SIZE_LIMIT,
                request,
                host,
            ),
            E::Content(ContentHeaderError::Redirect(_)) => xml::error_xml_with_host_id(
                "InvalidRedirectLocation",
                &client_error_message(source),
                request,
                host,
            ),
            E::DuplicateRedirect(value) => xml::text_argument_error_xml(
                &client_error_message(source),
                s3_types::WEBSITE_REDIRECT_LOCATION_HEADER_NAME,
                Some(value),
                request,
                host,
                true,
            ),
            E::DuplicateStorageClass(value) | E::InvalidStorageClass(value) => format!(
                "{XML_DECLARATION}<Error><Code>InvalidStorageClass</Code><Message>{}</Message>\
                 <StorageClassRequested>{}</StorageClassRequested>\
                 <RequestId>{}</RequestId><HostId>{}</HostId></Error>",
                client_error_message(source),
                xml::xml_escape_text(value),
                xml::xml_escape(request),
                xml::xml_escape(host)
            ),
            E::DisallowedStorageClass(value) => xml::text_argument_error_xml(
                &client_error_message(source),
                "x-amz-storage-class",
                Some(value),
                request,
                host,
                true,
            ),
            E::User(UserMetadataError::InvalidEncoding { name, value }) => {
                xml::text_argument_error_xml(
                    &client_error_message(source),
                    name,
                    Some(value.argument_value()),
                    request,
                    host,
                    true,
                )
            }
            E::User(UserMetadataError::EmptyDecodedWord) => xml::error_xml_with_host_id(
                "InternalError",
                &client_error_message(source),
                request,
                host,
            ),
            E::User(UserMetadataError::InvalidValue(_) | UserMetadataError::InvalidEntry(_))
            | E::Content(ContentHeaderError::InvalidValue(_)) => xml::error_xml(
                "InvalidRequest",
                &client_error_message(source),
                rejection.resource(),
                request,
            ),
            E::Encoding(_) => xml::error_xml(
                "InternalError",
                &client_error_message(source),
                rejection.resource(),
                request,
            ),
        };
        Self::new(source.http_status())
            .chunked_xml_body(body)
            .with_error_diagnostic(source)
    }

    pub(super) fn put_tags_error(rejection: &super::contracts::TagRejection) -> Self {
        use xml::InlineTagError as E;

        let ids = rejection.ids();
        let message = rejection.error().cause().to_string();
        let body = match rejection.error() {
            E::Header(value) => xml::text_argument_error_xml(
                &message,
                "x-amz-tagging",
                Some(value),
                ids.request_id(),
                ids.host_id(),
                true,
            ),
            E::InvalidKey(key) | E::ReservedKey(key) => xml::invalid_tag_error_xml(
                &message,
                Some(key),
                None,
                ids.request_id(),
                ids.host_id(),
            ),
            E::InvalidValue { key, value } => xml::invalid_tag_error_xml(
                &message,
                Some(key),
                Some(value),
                ids.request_id(),
                ids.host_id(),
            ),
            E::TooMany { .. } => {
                xml::error_xml_with_host_id("BadRequest", &message, ids.request_id(), ids.host_id())
            }
        };
        Self::new(400)
            .chunked_xml_body(body)
            .with_error_diagnostic(rejection.source())
    }

    pub(super) fn put_validation_error(rejection: &super::contracts::PutRejection) -> Self {
        use super::conditional::WriteConditionError;
        use super::contracts::PutValidationError as E;

        let ids = rejection.wire_ids();
        let source = rejection.source();
        let message = client_error_message(source);
        let fields = match rejection.kind() {
            E::ObjectLock(error) => {
                let body = match super::object_lock::argument_name(error) {
                    Some(name) => xml::text_argument_error_xml(
                        &message, name, rejection.argument_value(), ids.request_id(), ids.host_id(), true,
                    ),
                    None => xml::error_xml_with_host_id(
                        "InternalError", &message, ids.request_id(), ids.host_id(),
                    ),
                };
                return Self::new(source.http_status()).chunked_xml_body(body).with_error_diagnostic(source);
            }
            E::AclNotSupported => {
                let body = xml::error_xml_with_host_id(
                    "AccessControlListNotSupported", "The bucket does not allow ACLs", ids.request_id(), ids.host_id(),
                );
                return Self::new(400).chunked_xml_body(body).with_error_diagnostic(source);
            }
            E::LockNotConfigured => {
                let xml = xml::error_xml_with_host_id(
                    "InvalidRequest",
                    "Bucket is missing ObjectLockConfiguration",
                    ids.request_id(),
                    ids.host_id(),
                );
                return Self::new(400).chunked_xml_body(xml).with_error_diagnostic(source);
            }
            E::DuplicateIfMatch | E::DuplicateIfNoneMatch => {
                let xml = xml::error_xml_with_host_id("InvalidRequest", &message, ids.request_id(), ids.host_id());
                return Self::new(400).chunked_xml_body(xml).with_error_diagnostic(source);
            }
            E::RenameSource => "<Header>x-amz-rename-source</Header>".to_owned(),
            E::WriteOffset => "<Header>x-amz-write-offset-bytes</Header>".to_owned(),
            E::RenameObject => "<QueryParameter>renameObject</QueryParameter>".to_owned(),
            E::Condition(WriteConditionError::EmptyIfMatch) => {
                let xml = xml::invalid_argument_error_xml(
                    &message, "If-Match", None, ids.request_id(), ids.host_id(),
                );
                return Self::new(400).chunked_xml_body(xml).with_error_diagnostic(source);
            }
            E::Condition(error @ (WriteConditionError::IfMatch | WriteConditionError::IfNoneMatch)) => {
                let header = error.header();
                format!("<Header>{header}</Header><additionalMessage>We don't accept the provided value of {header} header for this API</additionalMessage>")
            }
            E::Condition(WriteConditionError::Both) => "<Header>If-Match,If-None-Match</Header><additionalMessage>Multiple conditional request headers present in the request</additionalMessage>".to_owned(),
            // KMS is a local unsupported capability, not an AWS-rejected condition.
            E::Kms => return Self::error_with_ids(source, rejection.resource(), ids),
        };
        let request_id = xml::xml_escape(ids.request_id());
        let host_id = xml::xml_escape(ids.host_id());
        Self::new(501)
            .header("Cache-Control", "no-store")
            .chunked_xml_body(format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>NotImplemented</Code>\
             <Message>{message}</Message>{fields}<RequestId>{request_id}</RequestId>\
             <HostId>{host_id}</HostId></Error>"
            ))
            .with_error_diagnostic(source)
    }

    fn invalid_version(
        prefix: &'static str,
        name: &'static str,
        value: &str,
        ids: &WireResponseIds,
    ) -> Self {
        let request_id = xml::xml_escape(ids.request_id());
        let host_id = xml::xml_escape(ids.host_id());
        let value = xml::escape_error_text(value);
        Self::new(400).chunked_xml_body(format!(
            "{prefix}<Error><Code>InvalidArgument</Code><Message>{INVALID_VERSION_MESSAGE}</Message>\
             <ArgumentName>{name}</ArgumentName><ArgumentValue>{value}</ArgumentValue>\
             <RequestId>{request_id}</RequestId><HostId>{host_id}</HostId></Error>"
        ))
    }

    fn client_error_response_with_ids(
        err: &ServerError,
        resource: &str,
        wire_ids: &WireResponseIds,
    ) -> Self {
        let request_id = wire_ids.request_id();
        let host_id = wire_ids.host_id();
        match err {
            ServerError::Execution(error) => {
                super::contracts::legacy_execution_error(error, resource, wire_ids)
            }
            ServerError::BucketNotFound { name } => {
                let body = xml::no_such_bucket_error_xml(name, request_id, host_id);
                Self::new(404).chunked_xml_body(body)
            }
            ServerError::ObjectNotFound { key, .. } | ServerError::DeleteMarkerHit { key, .. } => {
                let body = xml::no_such_key_error_xml(key, request_id, host_id);
                Self::new(404).chunked_xml_body(body)
            }
            ServerError::HeadDeleteMarkerMethodNotAllowed {
                version_id,
                last_modified,
            } => Self::delete_marker_method_not_allowed(*version_id, *last_modified),
            ServerError::PutMultipartUploadMethodNotAllowed => {
                let body =
                    xml::put_multipart_upload_method_not_allowed_error_xml(request_id, host_id);
                Self::new(405)
                    .header("Allow", "DELETE, POST, GET")
                    .chunked_xml_body(body)
            }
            ServerError::InvalidUploadPartNumber { value } => {
                let body = xml::invalid_argument_error_xml(
                    &client_error_message(err),
                    "partNumber",
                    Some(value),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::InvalidArgumentValue {
                reason,
                argument_name,
                argument_value,
            } => {
                let body = xml::invalid_argument_error_xml(
                    reason,
                    argument_name,
                    Some(argument_value),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::UploadPartMissingUploadId => {
                let body = xml::invalid_argument_error_xml(
                    &client_error_message(err),
                    "partNumber",
                    Some("partNumber"),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::UploadPartCopyMissingUploadId => {
                let body = xml::invalid_argument_error_xml_no_decl(
                    &client_error_message(err),
                    "partNumber",
                    Some("partNumber"),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::InvalidUploadPartCopyNumber { value } => {
                let body = xml::invalid_argument_error_xml_no_decl(
                    &client_error_message(err),
                    "partNumber",
                    Some(value),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::NoSuchBucketPolicy { bucket } => {
                let body = xml::no_such_bucket_policy_error_xml(bucket, request_id, host_id);
                Self::new(404).chunked_xml_body(body)
            }
            ServerError::AnonymousApiAccessDenied => {
                let body = xml::error_xml_with_host_id(
                    "AccessDenied",
                    &client_error_message(err),
                    request_id,
                    host_id,
                );
                Self::new(403).chunked_xml_body(body)
            }
            ServerError::BlockPublicPolicyAccessDenied {
                requester_principal,
                bucket,
            } => {
                let body = xml::error_xml_with_host_id(
                    "AccessDenied",
                    &format!(
                        "User: {} is not authorized to perform: s3:PutBucketPolicy on resource: \"arn:aws:s3:::{}\" because public policies are prevented by the BlockPublicPolicy setting in S3 Block Public Access.",
                        requester_principal, bucket
                    ),
                    request_id,
                    host_id,
                );
                Self::new(403).chunked_xml_body(body)
            }
            ServerError::SseCBlockedAccessDenied { .. } => {
                let body = format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
                     <Error>\
                     <Code>AccessDenied</Code>\
                     <Message>{}</Message>\
                     <RequestId>{}</RequestId>\
                     <HostId>{}</HostId>\
                     </Error>",
                    xml::xml_escape_text(&client_error_message(err)),
                    xml::xml_escape(request_id),
                    xml::xml_escape(host_id),
                );
                Self::new(403).chunked_xml_body(body)
            }
            ServerError::Auth(auth::AuthError::PresignedRequestExpired {
                x_amz_expires,
                expires_epoch,
                server_time_epoch,
            }) => {
                let body = xml::presigned_request_expired_error_xml(
                    *x_amz_expires,
                    *expires_epoch,
                    *server_time_epoch,
                    request_id,
                    host_id,
                );
                Self::new(403).chunked_xml_body(body)
            }
            ServerError::Auth(auth::AuthError::RequestNotYetValid {
                amz_date_epoch_millis,
                expires_epoch,
                server_time_epoch,
            }) => {
                let body = xml::request_not_yet_valid_error_xml(
                    *amz_date_epoch_millis,
                    *expires_epoch,
                    *server_time_epoch,
                    request_id,
                    host_id,
                );
                Self::new(403).chunked_xml_body(body)
            }
            ServerError::Auth(auth::AuthError::SignatureMismatch { diagnostics }) => {
                let body = xml::signature_does_not_match_error_xml(
                    diagnostics.as_deref(),
                    request_id,
                    host_id,
                );
                Self::new(403).chunked_xml_body(body)
            }
            ServerError::Auth(auth::AuthError::UnknownAccessKey { access_key_id }) => {
                let body = xml::invalid_access_key_error_xml(access_key_id, request_id, host_id);
                Self::new(403).chunked_xml_body(body)
            }
            ServerError::Auth(
                auth::AuthError::MissingQueryParam { .. }
                | auth::AuthError::InvalidQueryParam { .. },
            ) => {
                let body = xml::error_xml_with_host_id(
                    "AuthorizationQueryParametersError",
                    &client_error_message(err),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::Auth(
                auth::AuthError::MalformedAuthComponents | auth::AuthError::MalformedSignedHeaders,
            ) => {
                let body = xml::error_xml_with_host_id(
                    "AuthorizationHeaderMalformed",
                    &client_error_message(err),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::Auth(auth::AuthError::InvalidHeaderCredentialRegion {
                expected_region,
                ..
            }) => {
                let body = xml::error_xml_with_region(
                    "AuthorizationHeaderMalformed",
                    &client_error_message(err),
                    request_id,
                    host_id,
                    expected_region,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::Auth(auth::AuthError::InvalidHeaderCredentialService { .. }) => {
                let body = xml::error_xml_with_host_id(
                    "AuthorizationHeaderMalformed",
                    &client_error_message(err),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::GetEncryption(server_core::error::GetEncryptionError::WrongKey)
            | ServerError::AccessDenied
            | ServerError::ObjectLockProtectedAccessDenied
            | ServerError::Auth(auth::AuthError::MissingAuth)
            | ServerError::Auth(auth::AuthError::AccessDenied) => {
                let body = xml::error_xml_with_host_id(
                    "AccessDenied",
                    &client_error_message(err),
                    request_id,
                    host_id,
                );
                Self::new(403).chunked_xml_body(body)
            }
            ServerError::XAmzContentSHA256Mismatch {
                client_hash,
                server_hash,
            } => {
                let body = format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
                     <Error>\
                     <Code>XAmzContentSHA256Mismatch</Code>\
                     <Message>{}</Message>\
                     <ClientComputedContentSHA256>{}</ClientComputedContentSHA256>\
                     <S3ComputedContentSHA256>{}</S3ComputedContentSHA256>\
                     <Resource>{}</Resource>\
                     <RequestId>{}</RequestId>\
                     <HostId>{}</HostId>\
                     </Error>",
                    xml::xml_escape(&client_error_message(err)),
                    xml::xml_escape(client_hash),
                    xml::xml_escape(server_hash),
                    xml::xml_escape(resource),
                    xml::xml_escape(request_id),
                    xml::xml_escape(host_id),
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::PresignedStreamingContentSHA256Mismatch {
                client_hash,
                server_hash,
            } => Self::payload_hash_mismatch(err, client_hash, server_hash, wire_ids),
            ServerError::Auth(auth::AuthError::UnsignedHeaders { headers }) => {
                let body =
                    xml::headers_not_signed_error_xml(&headers.join(";"), request_id, host_id);
                Self::new(403).chunked_xml_body(body)
            }
            ServerError::Auth(auth::AuthError::UnexpectedSecurityToken { token }) => {
                let body = xml::invalid_token_error_xml(
                    &client_error_message(err),
                    token,
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::Auth(auth::AuthError::ExpiredSessionToken { tokens }) => {
                let body = xml::expired_token_error_xml(tokens, request_id, host_id);
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::Auth(auth::AuthError::DuplicateAuthorizationHeader) => {
                let body = xml::header_not_implemented_xml("Authorization", resource, request_id);
                Self::new(501).chunked_xml_body(body)
            }
            ServerError::Auth(auth::AuthError::MultipleAuthMechanisms { authorization }) => {
                let body = xml::invalid_argument_error_xml(
                    &client_error_message(err),
                    "Authorization",
                    Some(authorization),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::MaxMessageLengthExceeded {
                max_message_length_bytes,
            } => {
                let body = format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
                     <Error>\
                     <Code>MaxMessageLengthExceeded</Code>\
                     <Message>{}</Message>\
                     <MaxMessageLengthBytes>{}</MaxMessageLengthBytes>\
                     <RequestId>{}</RequestId>\
                     <HostId>{}</HostId>\
                     </Error>",
                    xml::xml_escape(&client_error_message(err)),
                    max_message_length_bytes,
                    xml::xml_escape(request_id),
                    xml::xml_escape(host_id),
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::HeaderNotImplemented { header } => {
                let body = xml::header_not_implemented_xml(header, resource, request_id);
                Self::new(501).chunked_xml_body(body)
            }
            ServerError::QueryParameterNotImplemented { query_parameter } => {
                let body =
                    xml::query_parameter_not_implemented_xml(query_parameter, resource, request_id);
                Self::new(501).chunked_xml_body(body)
            }
            ServerError::InvalidSseCustomerKeyMd5
            | ServerError::MissingSseCustomerAlgorithm
            | ServerError::MissingSseCustomerKey
            | ServerError::MissingSseCustomerKeyMd5 => {
                let body = xml::invalid_argument_error_xml(
                    &client_error_message(err),
                    "x-amz-server-side-encryption",
                    None,
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::InvalidEncryptionAlgorithmError { value } => {
                let body = xml::invalid_encryption_algorithm_error_xml(
                    &client_error_message(err),
                    value,
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::DuplicateChecksumHeader { header, value } => {
                let body = xml::invalid_argument_error_xml(
                    &client_error_message(err),
                    header,
                    Some(value),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::InvalidManagedEncryptionReadHeader { header } => {
                let details =
                    managed_encryption_read_header_details(ReadHeaderFormat::Standard, header);
                Self::new(400).chunked_xml_body(xml::text_argument_error_xml(
                    details.message,
                    details.argument_name,
                    details.argument_value,
                    request_id,
                    host_id,
                    details.xml_declaration,
                ))
            }
            ServerError::InvalidVersionId { argument_value } => {
                Self::invalid_version(XML_DECLARATION, "versionId", argument_value, wire_ids)
            }
            ServerError::WrongRegion {
                expected_region,
                bucket_region_header,
                ..
            } => {
                let body = xml::error_xml_with_region(
                    "AuthorizationHeaderMalformed",
                    &client_error_message(err),
                    request_id,
                    host_id,
                    expected_region,
                );
                let mut response = Self::new(400);
                if *bucket_region_header {
                    response = response.header("x-amz-bucket-region", expected_region);
                }
                response.chunked_xml_body(body)
            }
            ServerError::InvalidBucketNamespace {
                bucket_namespace, ..
            } => {
                let body = xml::error_xml_with_bucket_namespace(
                    "InvalidBucketNamespace",
                    &client_error_message(err),
                    bucket_namespace,
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::MissingNamespaceHeader => {
                let body = xml::namespace_header_error_xml(
                    "MissingNamespaceHeader",
                    &client_error_message(err),
                    "x-amz-bucket-namespace",
                    None,
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::AccountRegionalNamespaceHeaderRequiresSuffix { bucket } => {
                let body = xml::namespace_header_error_xml(
                    "InvalidNamespaceHeader",
                    &client_error_message(err),
                    bucket,
                    None,
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::GlobalNamespaceHeaderRejectedForAccountRegionalBucket { bucket } => {
                let body = xml::namespace_header_error_xml(
                    "InvalidNamespaceHeader",
                    &client_error_message(err),
                    "global",
                    Some(bucket),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::InvalidRedirectLocation { .. } => {
                let body = xml::error_xml_with_host_id(
                    err.s3_error_code(),
                    &client_error_message(err),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::InvalidPolicyDocument { .. } => {
                let body = xml::error_xml_with_host_id(
                    "InvalidPolicyDocument",
                    &client_error_message(err),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::GetEncryption(
                server_core::error::GetEncryptionError::MissingKey
                | server_core::error::GetEncryptionError::UnexpectedKey,
            )
            | ServerError::WriteObjectLockRequiresChecksum
            | ServerError::InvalidRequestHostId { .. } => {
                let body = xml::error_xml_with_host_id(
                    "InvalidRequest",
                    &client_error_message(err),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::KeyTooLongError {
                size,
                max_size_allowed,
            } => {
                let body =
                    xml::key_too_long_error_xml(*size, *max_size_allowed, request_id, host_id);
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::MetadataTooLargeDetailed {
                size,
                max_size_allowed,
            } => {
                let body = xml::metadata_too_large_error_xml(
                    *size,
                    *max_size_allowed,
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::RequestHeaderSectionTooLarge => {
                let body = xml::request_header_section_too_large_error_xml(
                    super::MAX_WRITE_REQUEST_HEADER_SECTION_SIZE,
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::ChecksumDigestMismatch { .. } => {
                let body = xml::error_xml_with_host_id(
                    "BadDigest",
                    &client_error_message(err),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::PostPolicyAccessDenied { .. }
            | ServerError::PostPolicyConditionAccessDenied { .. }
            | ServerError::PostObjectNoAccessKeyPresented => {
                let body = xml::error_xml_with_host_id(
                    "AccessDenied",
                    &client_error_message(err),
                    request_id,
                    host_id,
                );
                Self::new(403).chunked_xml_body(body)
            }
            ServerError::NoSuchUpload { upload_id } => {
                let body = xml::no_such_upload_error_xml(upload_id, request_id, host_id);
                Self::new(404).chunked_xml_body(body)
            }
            ServerError::ObjectRetentionDateOutOfRange => {
                Self::new(500).chunked_xml_body(xml::error_xml_with_host_id(
                    err.s3_error_code(),
                    &client_error_message(err),
                    request_id,
                    host_id,
                ))
            }
            ServerError::MalformedXMLNoDecl { .. } => {
                let body = xml::complete_multipart_malformed_xml_error_xml(request_id, host_id);
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::MalformedXML { .. } => {
                let body = xml::error_xml_with_host_id(
                    err.s3_error_code(),
                    &client_error_message(err),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::InvalidRange {
                range_requested,
                total_size,
            } => {
                let body =
                    xml::invalid_range_error_xml(range_requested, *total_size, request_id, host_id);
                Self::new(416).chunked_xml_body(body)
            }
            ServerError::IncompleteBody
            | ServerError::MissingContentLength
            | ServerError::MalformedTrailerError { .. } => {
                let body = xml::error_xml_with_host_id(
                    err.s3_error_code(),
                    &client_error_message(err),
                    request_id,
                    host_id,
                );
                Self::new(err.http_status()).chunked_xml_body(body)
            }
            ServerError::InvalidChunkSize {
                chunk,
                chunk_size,
                min_size,
            } => {
                let body = xml::invalid_chunk_size_error_xml(
                    // AWS reports the 1-based number of the chunk at which the
                    // undersized predecessor is detected.
                    chunk + 1,
                    *chunk_size,
                    *min_size,
                    request_id,
                    host_id,
                );
                Self::new(403).chunked_xml_body(body)
            }
            ServerError::UnsupportedStreamingToken { token } => {
                let body = xml::invalid_argument_error_xml(
                    &client_error_message(err),
                    "x-amz-content-sha256",
                    Some(token),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::PostObjectHeaderAuthUnsupported => {
                let body = xml::invalid_argument_error_xml(
                    &client_error_message(err),
                    "x-amz-content-sha256",
                    None,
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::DeleteObjectsKeyTooLong {
                size,
                max_size_allowed,
            } => {
                let body = xml::delete_objects_key_too_long_error_xml(
                    *size,
                    *max_size_allowed,
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::InvalidTag {
                tag_key, tag_value, ..
            } => {
                let body = xml::invalid_tag_error_xml(
                    &client_error_message(err),
                    tag_key.as_deref(),
                    tag_value.as_deref(),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::InvalidTaggingHeader { value } => {
                let body = xml::text_argument_error_xml(
                    &client_error_message(err),
                    "x-amz-tagging",
                    Some(value),
                    request_id,
                    host_id,
                    true,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::IllegalVersioningConfiguration { .. } => {
                let body = xml::error_xml_with_host_id(
                    err.s3_error_code(),
                    &client_error_message(err),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::NoSuchPublicAccessBlockConfiguration { bucket } => {
                let body = xml::no_such_public_access_block_error_xml(bucket, request_id, host_id);
                Self::new(404).chunked_xml_body(body)
            }
            ServerError::MalformedPolicy { reason, detail } => {
                let body =
                    xml::malformed_policy_error_xml(reason, detail.as_deref(), request_id, host_id);
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::PreconditionFailed { condition } => {
                let body = xml::precondition_failed_error_xml(condition, request_id, host_id);
                Self::new(412).chunked_xml_body(body)
            }
            ServerError::EvaluatedCondition(evaluation) => match evaluation.outcome() {
                ConditionalOutcome::MissingWriteSubject { bucket, key } => Self::error_with_ids(
                    &ServerError::ObjectNotFound {
                        bucket: bucket.to_string(),
                        key: key.to_string(),
                    },
                    resource,
                    wire_ids,
                ),
                ConditionalOutcome::PreconditionFailed(condition) => {
                    Self::precondition_failed_with_ids(condition, wire_ids)
                }
                ConditionalOutcome::NotModified {
                    etag,
                    last_modified,
                } => Self::not_modified(etag, last_modified),
            },
            ServerError::ConditionalRequestConflict { key, condition } => {
                let body = xml::conditional_request_conflict_error_xml(
                    key, condition, request_id, host_id,
                );
                Self::new(409).chunked_xml_body(body)
            }
            ServerError::InvalidPartNumber {
                part_number,
                parts_count,
            } => {
                let body = xml::invalid_part_number_error_xml(
                    *part_number,
                    *parts_count,
                    request_id,
                    host_id,
                );
                Self::new(416).chunked_xml_body(body)
            }
            ServerError::Auth(auth::AuthError::InvalidQueryCredentialRegion {
                expected_region,
                ..
            }) => {
                let body = format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
                     <Error>\
                     <Code>AuthorizationQueryParametersError</Code>\
                     <Message>{}</Message>\
                     <Region>{}</Region>\
                     <RequestId>{}</RequestId>\
                     <HostId>{}</HostId>\
                     </Error>",
                    xml::xml_escape_text(&client_error_message(err)),
                    xml::xml_escape(expected_region),
                    xml::xml_escape(request_id),
                    xml::xml_escape(host_id),
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::Auth(auth::AuthError::InvalidQueryCredentialService { .. }) => {
                let body = format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
                     <Error>\
                     <Code>AuthorizationQueryParametersError</Code>\
                     <Message>{}</Message>\
                     <RequestId>{}</RequestId>\
                     <HostId>{}</HostId>\
                     </Error>",
                    xml::xml_escape_text(&client_error_message(err)),
                    xml::xml_escape(request_id),
                    xml::xml_escape(host_id),
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::Auth(auth::AuthError::InvalidCredentialScopeRegion {
                param,
                credential,
                expected_region,
                ..
            }) => {
                let body = format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
                     <Error>\
                     <Code>InvalidArgument</Code>\
                     <Message>{}</Message>\
                     <ArgumentName>{}</ArgumentName>\
                     <ArgumentValue>{}</ArgumentValue>\
                     <Region>{}</Region>\
                     <RequestId>{}</RequestId>\
                     <HostId>{}</HostId>\
                     </Error>",
                    xml::xml_escape_text(&client_error_message(err)),
                    xml::xml_escape(param),
                    xml::xml_escape(credential),
                    xml::xml_escape(expected_region),
                    xml::xml_escape(request_id),
                    xml::xml_escape(host_id),
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::Auth(auth::AuthError::InvalidCredentialScopeService {
                param,
                credential,
                ..
            }) => {
                let body = xml::invalid_argument_error_xml(
                    &client_error_message(err),
                    param,
                    Some(credential),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::CompleteMultipartMissingPartChecksum {
                algorithm,
                part_number,
            } => {
                let body = xml::complete_multipart_missing_part_checksum_error_xml(
                    algorithm,
                    *part_number,
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::CompleteMultipartChecksumHeaderInvalid { header_name } => {
                let body = xml::complete_multipart_checksum_header_invalid_error_xml(
                    header_name,
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::CompleteMultipartTooManyParts => {
                let body = xml::invalid_argument_error_xml_no_decl(
                    &client_error_message(err),
                    "CompleteMultipartUpload",
                    Some("CompleteMultipartUpload"),
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::CompleteMultipartEmptyIfMatch => {
                let body = xml::invalid_argument_error_xml_no_decl(
                    &client_error_message(err),
                    "If-Match",
                    None,
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::DeleteObjectEmptyIfMatch => {
                let body = xml::invalid_argument_error_xml(
                    &client_error_message(err),
                    "If-Match",
                    None,
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::CompleteMultipartIfNoneMatchNotImplemented => {
                let body = xml::complete_multipart_if_none_match_not_implemented_error_xml(
                    request_id, host_id,
                );
                Self::new(501)
                    .header("Cache-Control", "no-store")
                    .chunked_xml_body(body)
            }
            ServerError::CompleteMultipartExpectedSizeHeaderInvalid { value } => {
                let body = xml::complete_multipart_expected_size_header_invalid_error_xml(
                    value, request_id, host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::UploadPartCopyInvalidRange {
                range_header,
                source_size,
            } => {
                let body = xml::upload_part_copy_invalid_range_error_xml(
                    range_header,
                    *source_size,
                    request_id,
                    host_id,
                );
                Self::new(400).chunked_xml_body(body)
            }
            ServerError::UploadPartCopyPreconditionFailed { condition } => {
                let body = xml::upload_part_copy_precondition_failed_error_xml(
                    condition, request_id, host_id,
                );
                Self::new(412).chunked_xml_body(body)
            }
            _ => {
                let body = xml::error_xml(
                    err.s3_error_code(),
                    &client_error_message(err),
                    resource,
                    request_id,
                );
                let resp = Self::new(err.http_status()).chunked_xml_body(body);
                if matches!(err, ServerError::SlowDown) {
                    resp.header("Retry-After", "1")
                } else {
                    resp
                }
            }
        }
    }

    fn new(status_code: u16) -> Self {
        Self {
            status_code,
            headers: Vec::new(),
            wire_headers: Vec::new(),
            body: Vec::new(),
            stream: None,
            error_diagnostic: None,
            include_wire_ids: true,
        }
    }

    fn with_error_diagnostic(self, err: &ServerError) -> Self {
        self.with_error_code_and_cause(err.s3_error_code(), err)
    }

    fn with_error_code_and_cause(mut self, error_code: &'static str, cause: &ServerError) -> Self {
        self.error_diagnostic = Some(ErrorDiagnostic {
            status_code: self.status_code,
            error_code,
            cause_label: cause.diagnostic_cause_label(),
            cause_chain: cause.diagnostic_cause_chain(),
        });
        self
    }

    fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_string(), value.to_string()));
        self
    }

    fn wire_header(mut self, name: &str, value: &str) -> Self {
        if value.is_ascii() {
            return self.header(name, value);
        }
        let bytes = value
            .chars()
            .map(|character| {
                u8::try_from(character).expect("system metadata content field is Latin-1")
            })
            .collect();
        self.wire_headers.push((name.to_string(), bytes));
        self
    }

    fn xml_body(mut self, xml: String) -> Self {
        self.body = xml.into_bytes();
        self.stream = None;
        self.headers
            .push(("Content-Type".to_string(), "application/xml".to_string()));
        self.headers
            .push(("Content-Length".to_string(), self.body.len().to_string()));
        self
    }

    fn fixed_body(mut self, body: Vec<u8>) -> Self {
        self.body = body;
        self.stream = None;
        self.headers
            .push(("Content-Length".to_string(), self.body.len().to_string()));
        self
    }

    fn fixed_xml_body_no_content_type(self, xml: String) -> Self {
        self.fixed_body(xml.into_bytes())
    }

    fn chunked_xml_body_no_content_type(self, xml: String) -> Self {
        self.chunked_body(xml.into_bytes())
    }

    fn chunked_body(mut self, body: Vec<u8>) -> Self {
        self.body = Vec::new();
        self.stream = Some(ReadHandle::from_buffered_bytes(body));
        self
    }

    fn chunked_xml_body(self, xml: String) -> Self {
        self.header("Content-Type", "application/xml")
            .chunked_body(xml.into_bytes())
    }

    fn json_body(mut self, json: String) -> Self {
        self.body = json.into_bytes();
        self.stream = None;
        self.headers
            .push(("Content-Type".to_string(), "application/json".to_string()));
        self.headers
            .push(("Content-Length".to_string(), self.body.len().to_string()));
        self
    }

    fn streaming_body(mut self, body: ReadHandle, content_length: u64) -> Self {
        self.headers
            .push(("Content-Length".to_string(), content_length.to_string()));
        self.body = Vec::new();
        self.stream = Some(body);
        self
    }

    fn apply_sse_customer_headers(
        mut self,
        sse_customer: Option<&SseCustomerResponseHeaders>,
    ) -> Self {
        let Some(sse_customer) = sse_customer else {
            return self;
        };
        self = self.header(
            "x-amz-server-side-encryption-customer-algorithm",
            SSE_CUSTOMER_ALGORITHM,
        );
        self.header(
            "x-amz-server-side-encryption-customer-key-md5",
            &sse_customer.key_md5_b64,
        )
    }

    fn apply_managed_encryption_headers(
        self,
        managed_encryption: Option<ManagedEncryptionAlgorithm>,
    ) -> Self {
        let Some(managed_encryption) = managed_encryption else {
            return self;
        };
        self.header("x-amz-server-side-encryption", managed_encryption.as_str())
    }

    fn apply_system_metadata_headers(mut self, metadata: &SystemMetadata) -> Self {
        if let Some(content_type) = metadata.content_type() {
            self = self.wire_header("Content-Type", content_type.as_str());
        } else {
            self = self.header("Content-Type", "binary/octet-stream");
        }
        if let Some(content_encoding) = metadata.content_encoding() {
            self = self.wire_header("Content-Encoding", content_encoding.as_str());
        }
        if let Some(cache_control) = metadata.cache_control() {
            self = self.wire_header("Cache-Control", cache_control.as_str());
        }
        if let Some(content_disposition) = metadata.content_disposition() {
            self = self.wire_header("Content-Disposition", content_disposition.as_str());
        }
        if let Some(content_language) = metadata.content_language() {
            self = self.wire_header("Content-Language", content_language.as_str());
        }
        if let Some(expires) = metadata.expires() {
            self = self.wire_header("Expires", expires.as_str());
        }
        if let Some(redirect) = metadata.website_redirect_location() {
            self = self.wire_header("x-amz-website-redirect-location", redirect.as_str());
        }
        self
    }

    fn apply_user_metadata_headers(
        mut self,
        metadata: &crate::metadata_blob::MetadataBlob,
        read: MetadataRead,
    ) -> Self {
        for entry in metadata.iter() {
            if entry.key == "x-amz-meta-" {
                self = self.header("x-amz-missing-meta", "1");
            } else {
                self = self.header(&entry.key, &entry.response_value(read));
            }
        }
        self
    }

    fn apply_object_lock_headers(mut self, object_lock: ObjectLockState) -> Self {
        if let Some(retention) = object_lock.retention {
            self = self.header("x-amz-object-lock-mode", retention.mode.as_str());
            self = self.header(
                "x-amz-object-lock-retain-until-date",
                &format_object_lock_header_timestamp(retention.retain_until_unix_millis()),
            );
        }
        if let Some(legal_hold) = object_lock.legal_hold.as_legal_hold_status() {
            self = self.header("x-amz-object-lock-legal-hold", legal_hold.as_str());
        }
        self
    }

    fn apply_tagging_count_header(mut self, tag_count: Option<usize>) -> Self {
        if let Some(count) = tag_count {
            self = self.header("x-amz-tagging-count", &count.to_string());
        }
        self
    }

    fn apply_checksum_mode_headers(mut self, metadata: &SystemMetadata) -> Self {
        for (name, value) in metadata.checksum_header_pairs() {
            self = self.header(name, value);
        }
        self
    }

    fn apply_get_checksum(
        self,
        mode: GetChecksumMode,
        checksum: GetSelectionChecksum,
        metadata: &SystemMetadata,
    ) -> Self {
        if mode == GetChecksumMode::Omitted {
            return self;
        }
        match checksum {
            GetSelectionChecksum::Object => self.apply_checksum_mode_headers(metadata),
            GetSelectionChecksum::Part(part) => self.apply_part_checksum(&part, metadata),
            GetSelectionChecksum::Unavailable => self,
        }
    }

    fn apply_part_checksum(mut self, part: &RawChecksum, metadata: &SystemMetadata) -> Self {
        use base64::Engine;
        let b64 = base64::engine::general_purpose::STANDARD.encode(part.bytes());
        self = self.header(part.algorithm().header_name(), &b64);
        if let Some(checksum_type) = metadata.checksum_type() {
            self = self.header("x-amz-checksum-type", checksum_type.as_str());
        }
        self
    }

    fn apply_lifecycle_expiration_header(
        self,
        expiration: Option<&LifecycleExpirationHeader>,
    ) -> Self {
        let Some(expiration) = expiration else {
            return self;
        };
        let value = match &expiration.rule_id {
            Some(rule_id) => format!(
                "expiry-date=\"{}\", rule-id=\"{}\"",
                format_http_date(expiration.expiry_time_millis),
                uri_encode(rule_id)
            ),
            None => format!(
                "expiry-date=\"{}\"",
                format_http_date(expiration.expiry_time_millis)
            ),
        };
        self.header("x-amz-expiration", &value)
    }

    fn apply_lifecycle_abort_headers(mut self, abort: Option<&LifecycleAbortHeaders>) -> Self {
        let Some(abort) = abort else {
            return self;
        };
        self = self.header(
            "x-amz-abort-date",
            &format_http_date(abort.abort_time_millis),
        );
        if let Some(rule_id) = &abort.rule_id {
            self = self.header("x-amz-abort-rule-id", &uri_encode(rule_id));
        }
        self
    }

    /// Build a response for a successful `PutObject`.
    #[must_use]
    pub fn put_object(result: &PutObjectResult) -> Self {
        let mut resp = Self::new(200).header("ETag", &result.etag);
        if result.version_id.is_versioned() {
            let vid = format_version_id(result.version_id);
            resp = resp.header("x-amz-version-id", &vid);
        }
        resp.apply_checksum_mode_headers(&result.system_metadata)
            .apply_lifecycle_expiration_header(result.lifecycle_expiration.as_ref())
            .apply_managed_encryption_headers(result.managed_encryption)
    }

    /// Build a response for a successful POST Object.
    ///
    /// `success_status`: one of 200, 201, 204 (default).
    /// For 201, an XML body with bucket/key/etag is returned. If
    /// `success_redirect` is present and valid, return a 303 redirect instead.
    #[must_use]
    pub fn post_object(
        result: &PutObjectResult,
        bucket: &str,
        key: &str,
        success_status: u16,
        success_redirect: Option<&str>,
        location: Option<&str>,
    ) -> Self {
        let mut resp = if let Some(location) = success_redirect.and_then(|redirect_url| {
            success_action_redirect_location(redirect_url, bucket, key, &result.etag)
        }) {
            Self::new(303).header("Location", &location)
        } else {
            let status = match success_status {
                200 | 201 => success_status,
                _ => 204,
            };
            if status == 201 {
                let body = xml::post_response_xml(bucket, key, &result.etag);
                Self::new(201).xml_body(body)
            } else {
                Self::new(status)
            }
        };
        if success_redirect.is_none() {
            if let Some(location) = location {
                resp = resp.header("Location", location);
            }
            resp = resp.apply_checksum_mode_headers(&result.system_metadata);
            if let Some(checksum_type) = result.system_metadata.checksum_type() {
                resp = resp.header("x-amz-checksum-type", checksum_type.as_str());
            }
        }
        resp = resp.header("ETag", &result.etag);
        if result.version_id.is_versioned() {
            let vid = format_version_id(result.version_id);
            resp = resp.header("x-amz-version-id", &vid);
        }
        resp.apply_lifecycle_expiration_header(result.lifecycle_expiration.as_ref())
            .apply_managed_encryption_headers(result.managed_encryption)
    }

    /// Build a response for a successful `CopyObject`.
    #[must_use]
    pub fn copy_object(result: &CopyObjectResult) -> Self {
        let body = xml::copy_object_result_xml(
            &result.etag,
            result.last_modified,
            &result.system_metadata,
        );
        let mut resp = Self::new(200).xml_body(body);
        if result.bucket_versioning != BucketVersioningState::Disabled {
            let vid = format_version_id(result.version_id);
            resp.headers.push(("x-amz-version-id".to_string(), vid));
        }
        if let Some(version_id) = result.copy_source_version_id {
            resp.headers.push((
                "x-amz-copy-source-version-id".to_string(),
                format_version_id(version_id),
            ));
        }
        resp.apply_lifecycle_expiration_header(result.lifecycle_expiration.as_ref())
            .apply_managed_encryption_headers(result.managed_encryption)
            .apply_sse_customer_headers(result.sse_customer.as_ref())
    }

    /// Build a response for a successful `GetObject`.
    /// Include stored checksum headers when requested.
    #[must_use]
    pub(super) fn get_object(result: GetObjectResult, checksum_mode: GetChecksumMode) -> Self {
        let mut resp = Self::new(200)
            .header("ETag", &result.etag)
            .header("Last-Modified", &format_http_date(result.last_modified))
            .header("Accept-Ranges", "bytes");
        if result.bucket_versioning != BucketVersioningState::Disabled {
            let vid = format_version_id(result.version_id);
            resp = resp.header("x-amz-version-id", &vid);
        }
        resp = resp
            .apply_system_metadata_headers(&result.system_metadata)
            .apply_user_metadata_headers(&result.metadata, MetadataRead::Get)
            .apply_object_lock_headers(result.object_lock)
            .apply_tagging_count_header(result.tag_count);

        resp.apply_get_checksum(
            checksum_mode,
            GetSelectionChecksum::Object,
            &result.system_metadata,
        )
        .apply_lifecycle_expiration_header(result.lifecycle_expiration.as_ref())
        .apply_managed_encryption_headers(result.managed_encryption)
        .apply_sse_customer_headers(result.sse_customer.as_ref())
        .streaming_body(result.body, result.size)
    }

    #[cfg(test)]
    pub(crate) fn into_test_body_bytes(self) -> Result<Vec<u8>, ServerError> {
        match self.stream {
            Some(mut stream) => {
                let mut out = Vec::new();
                while let Some(chunk) =
                    stream.next_chunk(crate::coordinator::INTERNAL_SEGMENT_SIZE)?
                {
                    out.extend_from_slice(&chunk);
                }
                Ok(out)
            }
            None => Ok(self.body),
        }
    }

    /// Build a response for a successful `HeadObject`.
    /// If `checksum_mode` is `Some("ENABLED")`, include stored checksum headers.
    #[must_use]
    pub fn head_object(result: &HeadObjectResult, checksum_mode: Option<&str>) -> Self {
        let mut resp = Self::new(200)
            .header("ETag", &result.etag)
            .header("Content-Length", &result.size.to_string())
            .header("Last-Modified", &format_http_date(result.last_modified))
            .header("Accept-Ranges", "bytes");
        if result.bucket_versioning != BucketVersioningState::Disabled {
            let vid = format_version_id(result.version_id);
            resp = resp.header("x-amz-version-id", &vid);
        }
        resp = resp
            .apply_system_metadata_headers(&result.system_metadata)
            .apply_user_metadata_headers(&result.metadata, MetadataRead::Head)
            .apply_object_lock_headers(result.object_lock)
            .apply_tagging_count_header(result.tag_count);

        // Checksum headers (only when ChecksumMode=ENABLED)
        if checksum_mode.is_some_and(|m| m.eq_ignore_ascii_case("ENABLED")) {
            resp = resp.apply_checksum_mode_headers(&result.system_metadata);
        }

        resp.apply_lifecycle_expiration_header(result.lifecycle_expiration.as_ref())
            .apply_managed_encryption_headers(result.managed_encryption)
            .apply_sse_customer_headers(result.sse_customer.as_ref())
    }

    /// Build a response for `HeadObject` with partNumber.
    #[must_use]
    pub fn head_object_part(result: &HeadObjectPartResult) -> Self {
        let mut resp = Self::new(206)
            .header("ETag", &result.etag)
            .header("Content-Length", &result.part_size.to_string())
            .header("Last-Modified", &format_http_date(result.last_modified))
            .header("Accept-Ranges", "bytes");
        if let Some(parts_count) = result.parts_count {
            resp = resp.header("x-amz-mp-parts-count", &parts_count.to_string());
        }
        if result.part_size != 0 {
            let content_range = format!(
                "bytes {}-{}/{}",
                result.part_start, result.part_end, result.total_size
            );
            resp = resp.header("Content-Range", &content_range);
        }
        if result.bucket_versioning != BucketVersioningState::Disabled {
            let vid = format_version_id(result.version_id);
            resp = resp.header("x-amz-version-id", &vid);
        }
        resp = resp
            .apply_system_metadata_headers(&result.system_metadata)
            .apply_user_metadata_headers(&result.metadata, MetadataRead::Head)
            .apply_object_lock_headers(result.object_lock)
            .apply_tagging_count_header(result.tag_count);

        if let Some(ref checksum) = result.checksum {
            resp = resp.apply_part_checksum(checksum, &result.system_metadata);
        }

        resp.apply_lifecycle_expiration_header(result.lifecycle_expiration.as_ref())
            .apply_managed_encryption_headers(result.managed_encryption)
    }

    /// Only a nonempty byte span is partial content.
    #[must_use]
    pub(super) fn get_object_range(
        result: GetObjectRangeResult,
        checksum_mode: GetChecksumMode,
    ) -> Self {
        use crate::range::ResolvedRange;
        let (resp, length) = match result.range {
            ResolvedRange::EmptyObject => (Self::new(200), 0),
            ResolvedRange::Bytes { start, end } => {
                let content_range = format!("bytes {start}-{end}/{}", result.size);
                (
                    Self::new(206).header("Content-Range", &content_range),
                    end - start + 1,
                )
            }
        };
        let mut resp = resp
            .header("ETag", &result.etag)
            .header("Last-Modified", &format_http_date(result.last_modified))
            .header("Accept-Ranges", "bytes");
        if result.bucket_versioning != BucketVersioningState::Disabled {
            let vid = format_version_id(result.version_id);
            resp = resp.header("x-amz-version-id", &vid);
        }
        resp = resp
            .apply_system_metadata_headers(&result.system_metadata)
            .apply_user_metadata_headers(&result.metadata, MetadataRead::Get)
            .apply_object_lock_headers(result.object_lock)
            .apply_tagging_count_header(result.tag_count);

        resp.apply_get_checksum(checksum_mode, result.checksum, &result.system_metadata)
            .apply_lifecycle_expiration_header(result.lifecycle_expiration.as_ref())
            .apply_managed_encryption_headers(result.managed_encryption)
            .apply_sse_customer_headers(result.sse_customer.as_ref())
            .streaming_body(result.body, length)
    }

    /// A zero-byte part has no byte range, including a final empty part
    /// of a nonempty object. Keep its multipart count and selected checksum.
    #[must_use]
    pub(super) fn get_object_part(
        result: GetObjectPartResult,
        checksum_mode: GetChecksumMode,
    ) -> Self {
        let status = if result.part_size == 0 { 200 } else { 206 };
        let mut resp = Self::new(status)
            .header("ETag", &result.etag)
            .header("Last-Modified", &format_http_date(result.last_modified))
            .header("Accept-Ranges", "bytes");
        if let Some(parts_count) = result.parts_count {
            resp = resp.header("x-amz-mp-parts-count", &parts_count.to_string());
        }
        // Only emit Content-Range for non-empty parts; a zero-byte part has
        // no valid byte range to express.
        if result.part_size != 0 {
            let content_range = format!(
                "bytes {}-{}/{}",
                result.part_start, result.part_end, result.size
            );
            resp = resp.header("Content-Range", &content_range);
        }
        if result.bucket_versioning != BucketVersioningState::Disabled {
            let vid = format_version_id(result.version_id);
            resp = resp.header("x-amz-version-id", &vid);
        }
        resp = resp
            .apply_system_metadata_headers(&result.system_metadata)
            .apply_user_metadata_headers(&result.metadata, MetadataRead::Get)
            .apply_object_lock_headers(result.object_lock)
            .apply_tagging_count_header(result.tag_count);

        resp.apply_get_checksum(checksum_mode, result.checksum, &result.system_metadata)
            .apply_lifecycle_expiration_header(result.lifecycle_expiration.as_ref())
            .apply_managed_encryption_headers(result.managed_encryption)
            .apply_sse_customer_headers(result.sse_customer.as_ref())
            .streaming_body(result.body, result.part_size)
    }

    /// Build a response for `DeleteObject` (204 No Content).
    #[must_use]
    pub fn delete_object(result: &DeleteObjectResult) -> Self {
        let mut resp = Self::new(204);
        if let Some(version_id) = result.version_id {
            let vid = format_version_id(version_id);
            resp = resp.header("x-amz-version-id", &vid);
        }
        if result.delete_marker {
            resp = resp.header("x-amz-delete-marker", "true");
        }
        resp
    }

    /// Headers shared by GET and HEAD against a delete-marker version.
    #[must_use]
    fn delete_marker_method_not_allowed(version_id: VersionId, last_modified: u64) -> Self {
        Self::new(405)
            .header("Allow", "DELETE")
            .header("x-amz-delete-marker", "true")
            .header("x-amz-version-id", &format_version_id(version_id))
            .header("Last-Modified", &format_http_date(last_modified))
    }

    /// Build a response for `CreateBucket`.
    #[must_use]
    pub fn create_bucket(location: &str) -> Self {
        Self::new(200).header("Location", &format!("/{location}"))
    }

    /// Build a response for `DeleteBucket`.
    #[must_use]
    pub fn delete_bucket() -> Self {
        Self::new(204)
    }

    /// Build a response for `HeadBucket`.
    #[must_use]
    pub fn head_bucket(info: &BucketSummary, region: &str) -> Self {
        Self::new(200)
            .header("Content-Type", "application/xml")
            .header("x-amz-access-point-alias", "false")
            .header("x-amz-bucket-arn", &format!("arn:aws:s3:::{}", info.name))
            .header("x-amz-bucket-region", region)
    }

    /// Build the empty `HeadBucket` response used when an account-regional
    /// bucket-name suffix routes the request to another region.
    #[must_use]
    pub fn head_bucket_region_redirect(region: &str) -> Self {
        Self::new(301)
            .header("Content-Type", "application/xml")
            .header("x-amz-bucket-region", region)
    }

    /// Build a response for `GetBucketLocation`.
    #[must_use]
    pub fn get_bucket_location(region: &str) -> Self {
        let body = xml::get_bucket_location_xml(bucket_location_constraint(region));
        Self::new(200).chunked_xml_body(body)
    }

    /// Build a response for `PutBucketVersioning`.
    #[must_use]
    pub fn put_bucket_versioning() -> Self {
        Self::new(200)
    }

    /// Build a response for `GetBucketVersioning`.
    #[must_use]
    pub fn get_bucket_versioning(state: BucketVersioningState) -> Self {
        let body = xml::get_bucket_versioning_xml(state);
        Self::new(200).chunked_xml_body_no_content_type(body)
    }

    /// Build a response for `PutObjectLockConfiguration`.
    #[must_use]
    pub fn put_bucket_object_lock_configuration() -> Self {
        Self::new(200)
    }

    /// Build a response for `GetObjectLockConfiguration`.
    #[must_use]
    pub fn get_bucket_object_lock_configuration(config: BucketObjectLockConfig) -> Self {
        let body = xml::get_bucket_object_lock_configuration_xml(config);
        Self::new(200).chunked_xml_body_no_content_type(body)
    }

    /// Build a response for `PutObjectRetention`.
    #[must_use]
    pub fn put_object_retention(version_id: VersionId) -> Self {
        Self::new(200).header("x-amz-version-id", &format_version_id(version_id))
    }

    /// Build a response for `GetObjectRetention`.
    #[must_use]
    pub fn get_object_retention(retention: Option<ObjectRetention>) -> Self {
        let body = xml::get_object_retention_xml(retention);
        Self::new(200).chunked_xml_body_no_content_type(body)
    }

    /// Build a response for `PutObjectLegalHold`.
    #[must_use]
    pub fn put_object_legal_hold(version_id: VersionId) -> Self {
        Self::new(200).header("x-amz-version-id", &format_version_id(version_id))
    }

    /// Build a response for `GetObjectLegalHold`.
    #[must_use]
    pub fn get_object_legal_hold(status: Option<LegalHoldStatus>) -> Self {
        let body = xml::get_object_legal_hold_xml(status);
        Self::new(200).chunked_xml_body_no_content_type(body)
    }

    /// Build a response for `PutBucketEncryption`.
    #[must_use]
    pub fn put_bucket_encryption() -> Self {
        Self::new(200)
    }

    /// Build a response for `DeleteBucketEncryption`.
    #[must_use]
    pub fn delete_bucket_encryption() -> Self {
        Self::new(204)
    }

    /// Build a response for `GetBucketEncryption`.
    #[must_use]
    pub fn get_bucket_encryption(config: EffectiveBucketEncryptionConfig) -> Self {
        let body = xml::get_bucket_encryption_xml(config);
        Self::new(200).chunked_xml_body_no_content_type(body)
    }

    /// Build a response for `ListBuckets`.
    #[must_use]
    pub fn list_buckets(
        buckets: &[BucketSummary],
        owner_canonical_id: &CanonicalUserId,
        region: &str,
        prefix: Option<&str>,
    ) -> Self {
        let body = xml::list_buckets_xml(buckets, owner_canonical_id, region, prefix);
        Self::new(200).chunked_xml_body(body)
    }

    /// Build a response for `ListObjectsV2`.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn list_objects_v2(
        bucket: &str,
        region: &str,
        prefix: Option<&str>,
        delimiter: Option<&str>,
        encoding_type: Option<&str>,
        continuation_token: Option<&str>,
        start_after: Option<&str>,
        fetch_owner: bool,
        max_keys: u32,
        result: &ListObjectsResult,
    ) -> Self {
        let body = xml::list_objects_v2_xml(
            bucket,
            prefix,
            delimiter,
            encoding_type,
            continuation_token,
            start_after,
            fetch_owner,
            max_keys,
            result,
        );
        Self::new(200)
            .header("x-amz-bucket-region", region)
            .chunked_xml_body(body)
    }

    /// Build a response for `ListObjects` v1.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn list_objects_v1(
        bucket: &str,
        region: &str,
        prefix: Option<&str>,
        delimiter: Option<&str>,
        marker: Option<&str>,
        encoding_type: Option<&str>,
        max_keys: u32,
        result: &ListObjectsResult,
    ) -> Self {
        let body = xml::list_objects_v1_xml(
            bucket,
            prefix,
            delimiter,
            marker,
            encoding_type,
            max_keys,
            result,
        );
        Self::new(200)
            .header("x-amz-bucket-region", region)
            .chunked_xml_body(body)
    }

    /// Build a response for `DeleteObjects` (batch delete).
    #[must_use]
    pub fn delete_objects(result: &DeleteObjectsResult, quiet: bool) -> Self {
        let body = xml::delete_objects_result_xml(&result.deleted, &result.errors, quiet);
        Self::new(200).chunked_xml_body(body)
    }

    /// Build a response for `ListObjectVersions`.
    #[must_use]
    pub fn list_object_versions(
        bucket: &str,
        prefix: Option<&str>,
        delimiter: Option<&str>,
        key_marker: Option<&str>,
        encoding_type: Option<&str>,
        max_keys: u32,
        result: &ListObjectVersionsResult,
    ) -> Self {
        let body = xml::list_object_versions_xml(
            bucket,
            prefix,
            delimiter,
            key_marker,
            encoding_type,
            max_keys,
            result,
        );
        Self::new(200).chunked_xml_body(body)
    }

    /// Build a 304 Not Modified response with `ETag` and Last-Modified headers, no body.
    #[must_use]
    pub fn not_modified(etag: &str, last_modified: u64) -> Self {
        Self::new(304)
            .header("ETag", etag)
            .header("Last-Modified", &format_http_date(last_modified))
    }

    /// Build a 412 Precondition Failed response with explicit wire IDs.
    #[must_use]
    pub fn precondition_failed_with_ids(condition: &str, wire_ids: &WireResponseIds) -> Self {
        let body = xml::precondition_failed_error_xml(
            condition,
            wire_ids.request_id(),
            wire_ids.host_id(),
        );
        Self::new(412).chunked_xml_body(body)
    }

    /// Build a response for `PutBucketCors` (200 OK, no body).
    #[must_use]
    pub fn put_bucket_cors() -> Self {
        Self::new(200)
    }

    /// Build a response for `GetBucketCors` (200 OK, XML body).
    #[must_use]
    pub fn get_bucket_cors(config_xml: &str) -> Self {
        Self::new(200).chunked_xml_body_no_content_type(config_xml.to_string())
    }

    /// Build a response for `DeleteBucketCors` (204 No Content).
    #[must_use]
    pub fn delete_bucket_cors() -> Self {
        Self::new(204)
    }

    /// Build a response for `PutBucketTagging` (204 No Content).
    #[must_use]
    pub fn put_bucket_tagging() -> Self {
        Self::new(204)
    }

    /// Build a response for `GetBucketTagging` (200 OK, XML body).
    #[must_use]
    pub fn get_bucket_tagging(xml: &str) -> Self {
        Self::new(200).chunked_xml_body_no_content_type(xml.to_string())
    }

    /// Build a response for `DeleteBucketTagging` (204 No Content).
    #[must_use]
    pub fn delete_bucket_tagging() -> Self {
        Self::new(204)
    }

    /// Build a response for S3 Control `ListTagsForResource` (200 OK, XML
    /// representation without a Content-Type header, matching AWS).
    #[must_use]
    pub fn list_tags_for_resource(xml: String) -> Self {
        Self::new(200).chunked_xml_body_no_content_type(xml)
    }

    /// Build a response for `TagResource` (204 No Content).
    #[must_use]
    pub fn tag_resource() -> Self {
        Self::new(204)
    }

    /// Build a response for `UntagResource` (204 No Content).
    #[must_use]
    pub fn untag_resource() -> Self {
        Self::new(204)
    }

    /// Build a pre-service HTTP parser rejection without service request IDs.
    #[must_use]
    pub fn outer_empty_bad_request() -> Self {
        let mut response = Self::new(400);
        response.include_wire_ids = false;
        response
    }

    /// Build the outer S3-shaped parser error observed on extension methods at
    /// the S3 Control endpoint.
    #[must_use]
    pub fn s3_control_frontend_bad_request(wire_ids: &WireResponseIds) -> Self {
        let body = xml::error_xml_with_host_id(
            "BadRequest",
            "An error occurred when parsing the HTTP request.",
            wire_ids.request_id(),
            wire_ids.host_id(),
        );
        Self::new(400).chunked_xml_body(body)
    }

    fn s3_control_error(
        status: u16,
        code: &str,
        message: &str,
        detail_xml: &str,
        wire_ids: &WireResponseIds,
    ) -> Self {
        let body = xml::s3_control_error_xml(
            code,
            message,
            detail_xml,
            wire_ids.request_id(),
            wire_ids.host_id(),
        );
        Self::new(status).chunked_xml_body(body)
    }

    /// Build the S3 Control URI error selected before authentication.
    #[must_use]
    pub fn s3_control_invalid_uri(uri: &str, wire_ids: &WireResponseIds) -> Self {
        Self::s3_control_error(
            400,
            "InvalidURI",
            "Couldn't parse the specified URI.",
            &format!("<URI>{}</URI>", xml::xml_escape(uri)),
            wire_ids,
        )
    }

    pub(super) fn routing_rejected(
        failure: crate::http::router::ResolvedS3RouteFailure,
    ) -> RenderedRoutingFailure {
        use crate::http::router::S3RouteIdentity as I;
        let invalid_bucket = failure.invalid_bucket_name().map(str::to_string);
        let (rejection, context, admission) = failure.into_parts();
        let (identity, source) = rejection.into_parts();
        let path = context.path.as_str();
        let method = context.method.as_str();
        let ids = &context.wire_ids;
        let request_id = ids.request_id();
        let host_id = ids.host_id();
        let response = match identity {
            I::InvalidBucket => {
                let bucket = invalid_bucket.expect("router selected invalid bucket name");
                Self::new(400)
                    .header("Connection", "close")
                    .chunked_xml_body(xml::routing_invalid_bucket_xml(
                        &bucket, request_id, host_id,
                    ))
                    .with_error_diagnostic(&source)
            }
            I::InvalidUri => Self::new(400)
                .header("Connection", "close")
                .chunked_xml_body(xml::routing_invalid_uri_xml(path, request_id, host_id))
                .with_error_diagnostic(&source),
            I::NullTarget => Self::new(400)
                .header("Content-Length", "0")
                .header("Connection", "close")
                .with_error_diagnostic(&source),
            I::BadMethod => Self::new(400)
                .header("Connection", "close")
                .chunked_xml_body(xml::routing_bad_method_xml(request_id, host_id))
                .with_error_diagnostic(&source),
            I::ObjectMethodNotAllowed => Self::new(405)
                .header("Allow", "HEAD, DELETE, GET, PUT")
                .chunked_xml_body(xml::routing_object_method_xml(method, request_id, host_id))
                .with_error_diagnostic(&source),
            I::KeyTooLong => Self::error_with_ids(&source, path, ids).header("Connection", "close"),
            I::MissingBucket
            | I::BucketObservationFailed
            | I::InvalidKey
            | I::MethodNotAllowed
            | I::MultipartMethodNotAllowed => Self::error_with_ids(&source, path, ids),
        };
        RenderedRoutingFailure {
            identity,
            source,
            context,
            admission,
            response,
        }
    }

    /// Build S3 Control's bodyless HEAD method rejection.
    #[must_use]
    pub fn s3_control_head_method_not_allowed() -> Self {
        Self::new(405).header("Allow", "DELETE, POST, GET")
    }

    /// Build S3 Control's nested method rejection.
    #[must_use]
    pub fn s3_control_method_not_allowed(method: &str, wire_ids: &WireResponseIds) -> Self {
        Self::s3_control_error(
            405,
            "MethodNotAllowed",
            "The specified method is not allowed against this resource.",
            &format!(
                "<Method>{}</Method><ResourceType>BUCKET_TAGS</ResourceType>",
                xml::xml_escape(method)
            ),
            wire_ids,
        )
        .header("Allow", "DELETE, POST, GET")
    }

    /// Build S3 Control's missing-Origin OPTIONS response.
    #[must_use]
    pub fn s3_control_options_missing_origin(wire_ids: &WireResponseIds) -> Self {
        Self::s3_control_error(
            400,
            "BadRequest",
            "Insufficient information. Origin request header needed.",
            "",
            wire_ids,
        )
    }

    /// Build the bounded S3 Control CORS missing-bucket response.
    #[must_use]
    pub fn s3_control_cors_bucket_not_found(method: &str, wire_ids: &WireResponseIds) -> Self {
        Self::s3_control_error(
            403,
            "AccessForbidden",
            "CORSResponse: Bucket not found",
            &format!(
                "<Method>{}</Method><ResourceType>BUCKET</ResourceType>",
                xml::xml_escape(method)
            ),
            wire_ids,
        )
    }

    /// Render a dispatch or authentication failure in the S3 Control envelope.
    #[must_use]
    pub fn s3_control_error_with_ids(err: &ServerError, wire_ids: &WireResponseIds) -> Self {
        let response = match err {
            ServerError::BucketNotFound { .. } => Self::s3_control_error(
                404,
                "NoSuchResource",
                "The specified resource doesn't exist.",
                "",
                wire_ids,
            ),
            ServerError::Auth(auth::AuthError::SignatureMismatch { diagnostics }) => {
                let body = xml::s3_control_signature_does_not_match_error_xml(
                    diagnostics.as_deref(),
                    wire_ids.request_id(),
                    wire_ids.host_id(),
                );
                Self::new(403).chunked_xml_body(body)
            }
            ServerError::Auth(auth::AuthError::InvalidHeaderCredentialService { .. }) => {
                Self::s3_control_error(
                    400,
                    "AuthorizationHeaderMalformed",
                    &client_error_message(err),
                    "",
                    wire_ids,
                )
            }
            ServerError::XAmzContentSHA256Mismatch {
                client_hash,
                server_hash,
            } => Self::s3_control_error(
                400,
                "XAmzContentSHA256Mismatch",
                &client_error_message(err),
                &format!(
                    "<ClientComputedContentSHA256>{}</ClientComputedContentSHA256>\
                     <S3ComputedContentSHA256>{}</S3ComputedContentSHA256>",
                    xml::xml_escape(client_hash),
                    xml::xml_escape(server_hash)
                ),
                wire_ids,
            ),
            _ => Self::s3_control_error(
                err.http_status(),
                err.s3_error_code(),
                &client_error_message(err),
                "",
                wire_ids,
            ),
        };
        response.with_error_diagnostic(err)
    }

    /// Build a response for `PutBucketAbac` (200 OK, no body).
    #[must_use]
    pub fn put_bucket_abac() -> Self {
        Self::new(200)
    }

    /// Build a response for `GetBucketAbac` (200 OK, XML body).
    #[must_use]
    pub fn get_bucket_abac(xml: &str) -> Self {
        Self::new(200).chunked_xml_body_no_content_type(xml.to_string())
    }

    /// Build a response for `PutBucketLifecycleConfiguration` (200 OK, no body).
    #[must_use]
    pub fn put_bucket_lifecycle() -> Self {
        Self::new(200)
    }

    /// Build a response for `GetBucketLifecycleConfiguration` (200 OK, XML body).
    ///
    /// Deliberately omits `x-amz-transition-default-minimum-object-size`:
    /// lifecycle storage-class transitions are not implemented, so returning
    /// AWS's default would advertise a setting that cannot be configured.
    /// See guides/aws-compatibility.md.
    #[must_use]
    pub fn get_bucket_lifecycle(xml: &str) -> Self {
        Self::new(200).fixed_xml_body_no_content_type(xml.to_string())
    }

    /// Build a response for `DeleteBucketLifecycle` (204 No Content).
    #[must_use]
    pub fn delete_bucket_lifecycle() -> Self {
        Self::new(204)
    }

    /// Build a response for `PutObjectTagging` (200 OK, no body).
    #[must_use]
    pub fn put_object_tagging() -> Self {
        Self::new(200)
    }

    /// Build a response for `GetObjectTagging` (200 OK, XML body).
    #[must_use]
    pub fn get_object_tagging(tags: Option<&s3_types::TagSet>) -> Self {
        Self::new(200).chunked_xml_body_no_content_type(xml::object_tagging_xml(tags))
    }

    /// Build a response for `DeleteObjectTagging` (204 No Content).
    #[must_use]
    pub fn delete_object_tagging() -> Self {
        Self::new(204)
    }

    /// Build a response for `PutBucketPublicAccessBlock` (200 OK, no body).
    #[must_use]
    pub fn put_bucket_public_access_block() -> Self {
        Self::new(200)
    }

    /// Build a response for `GetBucketPublicAccessBlock` (200 OK, XML body).
    #[must_use]
    pub fn get_bucket_public_access_block(config_xml: &str) -> Self {
        Self::new(200).chunked_xml_body_no_content_type(config_xml.to_string())
    }

    /// Build a response for `DeleteBucketPublicAccessBlock` (204 No Content).
    #[must_use]
    pub fn delete_bucket_public_access_block() -> Self {
        Self::new(204)
    }

    /// Build a response for `PutBucketOwnershipControls` (200 OK, no body).
    #[must_use]
    pub fn put_bucket_ownership_controls() -> Self {
        Self::new(200)
    }

    /// Build a response for `GetBucketOwnershipControls` (200 OK, XML body).
    #[must_use]
    pub fn get_bucket_ownership_controls(config_xml: &str) -> Self {
        Self::new(200).fixed_xml_body_no_content_type(config_xml.to_string())
    }

    /// Build a response for `DeleteBucketOwnershipControls` (204 No Content).
    #[must_use]
    pub fn delete_bucket_ownership_controls() -> Self {
        Self::new(204)
    }

    /// Build a response for `PutBucketPolicy` (204 No Content).
    #[must_use]
    pub fn put_bucket_policy() -> Self {
        Self::new(204)
    }

    /// Build a response for `GetBucketPolicy` (200 OK, JSON body).
    #[must_use]
    pub fn get_bucket_policy(policy: &str) -> Self {
        Self::new(200).json_body(policy.to_string())
    }

    /// Build a response for `GetBucketPolicyStatus` (200 OK, XML body).
    #[must_use]
    pub fn get_bucket_policy_status(is_public: bool) -> Self {
        let is_public = if is_public { "true" } else { "false" };
        Self::new(200).xml_body(format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><PolicyStatus xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><IsPublic>{is_public}</IsPublic></PolicyStatus>"
        ))
    }

    /// Build a response for `DeleteBucketPolicy` (204 No Content).
    #[must_use]
    pub fn delete_bucket_policy() -> Self {
        Self::new(204)
    }

    /// Build a response for `GetObjectAttributes` (200 OK, XML body).
    #[must_use]
    pub fn get_object_attributes(
        body_xml: &str,
        last_modified: u64,
        version_id: VersionId,
    ) -> Self {
        let mut resp = Self::new(200);
        resp.body = body_xml.as_bytes().to_vec();
        resp.headers
            .push(("Content-Length".to_string(), resp.body.len().to_string()));
        resp = resp.header("Last-Modified", &format_http_date(last_modified));
        if version_id.is_versioned() {
            resp = resp.header("x-amz-version-id", &format_version_id(version_id));
        }
        resp
    }

    /// Build a response for `PutBucketAcl` (200 OK, no body).
    #[must_use]
    pub fn put_bucket_acl() -> Self {
        Self::new(200)
    }

    /// Build a response for `GetBucketAcl`.
    #[must_use]
    pub fn get_bucket_acl(
        result: &GetBucketAclResult,
        owner_display_name: &str,
        grants: &[xml::RenderedAclGrant],
    ) -> Self {
        Self::new(200).chunked_xml_body(xml::acl_xml(
            owner_display_name,
            &result.owner_canonical_id,
            grants,
        ))
    }

    /// Build a response for `PutObjectAcl` (200 OK, optional version header).
    #[must_use]
    pub fn put_object_acl(version_id: VersionId) -> Self {
        let mut resp = Self::new(200);
        if version_id.is_versioned() {
            resp = resp.header("x-amz-version-id", &format_version_id(version_id));
        }
        resp
    }

    /// Build a response for `GetObjectAcl`.
    #[must_use]
    pub fn get_object_acl(
        result: &GetObjectAclResult,
        owner_display_name: &str,
        grants: &[xml::RenderedAclGrant],
    ) -> Self {
        let mut resp = Self::new(200).chunked_xml_body(xml::acl_xml(
            owner_display_name,
            &result.owner_canonical_id,
            grants,
        ));
        if result.version_id.is_versioned() {
            resp = resp.header("x-amz-version-id", &format_version_id(result.version_id));
        }
        resp
    }

    /// Build a response for `CreateMultipartUpload` (200 OK, XML body).
    #[must_use]
    pub fn create_multipart_upload(
        bucket: &str,
        key: &str,
        upload_id: &UploadId,
        ctx: CreateMultipartUploadResponseContext<'_>,
    ) -> Self {
        let body = xml::initiate_multipart_upload_xml(bucket, key, upload_id.as_str());
        let mut resp = Self::new(200).chunked_body(body.into_bytes());
        if let Some(algo) = ctx.checksum_algorithm {
            resp = resp.header("x-amz-checksum-algorithm", algo.as_str());
        }
        if let Some(checksum_type) = ctx.checksum_type {
            resp = resp.header("x-amz-checksum-type", checksum_type.as_str());
        }
        resp.apply_lifecycle_abort_headers(ctx.lifecycle_abort)
            .apply_managed_encryption_headers(ctx.managed_encryption)
            .apply_sse_customer_headers(ctx.sse_customer)
    }

    /// Build a response for `UploadPart` (200 OK, `ETag` header, optional checksum).
    #[must_use]
    pub fn upload_part(
        etag: &str,
        checksum: Option<&RawChecksum>,
        managed_encryption: Option<ManagedEncryptionAlgorithm>,
        sse_customer: Option<&SseCustomerResponseHeaders>,
    ) -> Self {
        let mut resp = Self::new(200).header("ETag", etag);
        if let Some(cksum) = checksum {
            use base64::Engine;
            let b64 = base64::engine::general_purpose::STANDARD.encode(cksum.bytes());
            resp = resp.header(cksum.algorithm().header_name(), &b64);
        }
        resp.apply_managed_encryption_headers(managed_encryption)
            .apply_sse_customer_headers(sse_customer)
    }

    /// Build a response for `UploadPartCopy` (200 OK, XML body with `CopyPartResult`).
    #[must_use]
    pub fn upload_part_copy(result: &UploadPartCopyResult) -> Self {
        let body =
            xml::copy_part_result_xml(&result.etag, result.last_modified, result.checksum.as_ref());
        let mut response = Self::new(200).xml_body(body);
        if let Some(version_id) = result.copy_source_version_id {
            response = response.header(
                "x-amz-copy-source-version-id",
                &format_version_id(version_id),
            );
        }
        response
            .apply_managed_encryption_headers(result.managed_encryption)
            .apply_sse_customer_headers(result.sse_customer.as_ref())
    }

    /// Build a response for `CompleteMultipartUpload` (200 OK, XML body).
    #[must_use]
    pub fn complete_multipart_upload(
        bucket: &str,
        key: &str,
        region: &str,
        result: &CompleteMultipartUploadResult,
    ) -> Self {
        let body = xml::complete_multipart_upload_xml(
            bucket,
            key,
            region,
            &result.etag,
            result.checksum_algorithm,
            result.checksum_type,
            result.checksum_value.as_deref(),
        );
        let mut resp = Self::new(200).chunked_xml_body(body);
        if result.version_id.is_versioned() {
            resp = resp.header("x-amz-version-id", &format_version_id(result.version_id));
        }
        resp.apply_lifecycle_expiration_header(result.lifecycle_expiration.as_ref())
            .apply_managed_encryption_headers(result.managed_encryption)
    }

    /// Build a complete-multipart `MalformedXML` response.
    #[must_use]
    pub fn complete_multipart_malformed_xml(wire_ids: &WireResponseIds) -> Self {
        let body = xml::complete_multipart_malformed_xml_error_xml(
            wire_ids.request_id(),
            wire_ids.host_id(),
        );
        Self::new(400).chunked_xml_body(body)
    }

    /// Build a complete-multipart `NoSuchUpload` response.
    #[must_use]
    pub fn complete_multipart_no_such_upload(upload_id: &str, wire_ids: &WireResponseIds) -> Self {
        let body = xml::complete_multipart_no_such_upload_error_xml(
            upload_id,
            wire_ids.request_id(),
            wire_ids.host_id(),
        );
        Self::new(404).chunked_xml_body(body)
    }

    /// Build a complete-multipart `InvalidPart` response.
    #[must_use]
    pub fn complete_multipart_invalid_part(
        upload_id: &str,
        part_number: u32,
        etag: &str,
        wire_ids: &WireResponseIds,
    ) -> Self {
        let body = xml::complete_multipart_invalid_part_error_xml(
            upload_id,
            part_number,
            etag,
            wire_ids.request_id(),
            wire_ids.host_id(),
        );
        Self::new(400).chunked_xml_body(body)
    }

    /// Build a complete-multipart `InvalidPartOrder` response.
    #[must_use]
    pub fn complete_multipart_invalid_part_order(
        upload_id: &str,
        wire_ids: &WireResponseIds,
    ) -> Self {
        let body = xml::complete_multipart_invalid_part_order_error_xml(
            upload_id,
            wire_ids.request_id(),
            wire_ids.host_id(),
        );
        Self::new(400).chunked_xml_body(body)
    }

    /// Build a complete-multipart `EntityTooSmall` response.
    #[must_use]
    pub fn complete_multipart_entity_too_small(
        proposed_size: u64,
        min_size_allowed: u64,
        part_number: u32,
        etag: &str,
        wire_ids: &WireResponseIds,
    ) -> Self {
        let body = xml::complete_multipart_entity_too_small_error_xml(
            proposed_size,
            min_size_allowed,
            part_number,
            etag,
            wire_ids.request_id(),
            wire_ids.host_id(),
        );
        Self::new(400).chunked_xml_body(body)
    }

    /// Build a response for `AbortMultipartUpload` (204 No Content).
    #[must_use]
    pub fn abort_multipart_upload() -> Self {
        Self::new(204)
    }

    /// Build a response for `ListMultipartUploads` (200 OK, XML body).
    #[must_use]
    pub fn list_multipart_uploads(
        request: xml::RenderedListMultipartUploadsRequest<'_>,
        result: &xml::RenderedListMultipartUploadsResult,
    ) -> Self {
        let body = xml::list_multipart_uploads_xml(request, result);
        Self::new(200).chunked_xml_body(body)
    }

    /// Build a response for `ListParts` (200 OK, XML body).
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn list_parts(
        bucket: &str,
        key: &str,
        upload_id: &str,
        part_number_marker: Option<u32>,
        max_parts: u32,
        initiator: &xml::RenderedCanonicalUser,
        owner: &xml::RenderedCanonicalUser,
        result: &ListPartsResult,
    ) -> Self {
        let body = xml::list_parts_xml(
            bucket,
            key,
            upload_id,
            part_number_marker,
            max_parts,
            initiator,
            owner,
            result,
        );
        Self::new(200)
            .chunked_xml_body(body)
            .apply_lifecycle_abort_headers(result.lifecycle_abort.as_ref())
    }

    /// Build a 200 response for a CORS preflight (headers added by caller).
    #[must_use]
    pub fn cors_preflight() -> Self {
        Self::new(200)
    }

    #[must_use]
    pub fn cors_invalid_requested_headers(value: &str, wire_ids: &WireResponseIds) -> Self {
        let reason =
            format!("Access-Control-Request-Headers \"{value}\" contains invalid character.");
        let body = xml::error_xml_with_host_id(
            "BadRequest",
            &reason,
            wire_ids.request_id(),
            wire_ids.host_id(),
        );
        Self::new(400)
            .chunked_xml_body(body)
            .with_error_diagnostic(&ServerError::BadRequest { reason })
    }

    fn cors_preflight_error(message: &str, method: &str, wire_ids: &WireResponseIds) -> Self {
        let body = xml::cors_preflight_error_xml(
            message,
            method,
            wire_ids.request_id(),
            wire_ids.host_id(),
        );
        Self::new(403).chunked_xml_body(body)
    }

    /// Build the CORS response used when the target bucket does not exist.
    #[must_use]
    pub fn cors_bucket_not_found(method: &str, wire_ids: &WireResponseIds) -> Self {
        Self::cors_preflight_error("CORSResponse: Bucket not found", method, wire_ids)
    }

    /// Build the CORS response used when the bucket has no CORS configuration.
    #[must_use]
    pub fn cors_not_enabled(method: &str, wire_ids: &WireResponseIds) -> Self {
        Self::cors_preflight_error(
            "CORSResponse: CORS is not enabled for this bucket.",
            method,
            wire_ids,
        )
    }

    /// Build the CORS response used when no configured rule matches.
    #[must_use]
    pub fn cors_request_not_allowed(method: &str, wire_ids: &WireResponseIds) -> Self {
        Self::cors_preflight_error(
            "CORSResponse: This CORS request is not allowed. This is usually because the evalution of Origin, request method / Access-Control-Request-Method or Access-Control-Request-Headers are not whitelisted by the resource's CORS spec.",
            method,
            wire_ids,
        )
    }

    /// Build a 403 Forbidden response.
    #[must_use]
    pub fn forbidden(host_id: &str) -> Self {
        let request_id = current_request_id();
        let body =
            xml::error_xml_with_host_id("AccessDenied", "Access Denied", &request_id, host_id);
        Self::new(403).chunked_xml_body(body)
    }

    /// Build a 403 Forbidden response with explicit wire IDs.
    #[must_use]
    pub fn forbidden_with_ids(wire_ids: &WireResponseIds) -> Self {
        let body = xml::error_xml_with_host_id(
            "AccessDenied",
            "Access Denied",
            wire_ids.request_id(),
            wire_ids.host_id(),
        );
        Self::new(403).chunked_xml_body(body)
    }

    /// Build an error response.
    #[must_use]
    pub fn error(err: &ServerError, resource: &str, host_id: &str) -> Self {
        let wire_ids = WireResponseIds::new(TEST_REQUEST_ID, host_id);
        Self::client_error_response_with_ids(err, resource, &wire_ids).with_error_diagnostic(err)
    }

    /// Build an error response with explicit wire IDs.
    #[must_use]
    pub fn error_with_ids(err: &ServerError, resource: &str, wire_ids: &WireResponseIds) -> Self {
        Self::client_error_response_with_ids(err, resource, wire_ids).with_error_diagnostic(err)
    }
}

fn format_object_lock_header_timestamp(millis: u64) -> String {
    if millis.is_multiple_of(1000) {
        xml::format_timestamp_secs(millis / 1000)
    } else {
        xml::format_object_lock_timestamp(millis)
    }
}

const WEEKDAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

/// PutObjectRetention echoes expired XML dates in US Pacific time, to
/// whole seconds. Only positive Unix instants reach this error.
pub(super) fn expired_retention_argument(millis: u64) -> String {
    let utc = i64::try_from(millis / 1000).expect("Unix milliseconds fit in signed seconds");
    let (year, _, _) = days_to_date(utc / 86_400);
    let sunday_on_or_after = |month, day| {
        let days = date_to_days(year, month, day);
        days + (3 - days).rem_euclid(7)
    };
    // US daylight saving starts at 02:00 PST and ends at 02:00 PDT.
    // The emergency rules in 1974 and 1975 advanced the spring transition.
    let start = match year {
        1974 => sunday_on_or_after(1, 6),
        1975 => sunday_on_or_after(2, 23),
        ..=1973 | 1976..=1986 => sunday_on_or_after(4, 24),
        1987..=2006 => sunday_on_or_after(4, 1),
        _ => sunday_on_or_after(3, 8),
    } * 86_400
        + 10 * 3600;
    let end = if year <= 2006 {
        sunday_on_or_after(10, 25)
    } else {
        sunday_on_or_after(11, 1)
    } * 86_400
        + 9 * 3600;
    let (local, zone) = if (start..end).contains(&utc) {
        (utc - 7 * 3600, "PDT")
    } else {
        (utc - 8 * 3600, "PST")
    };
    let days = local.div_euclid(86_400);
    let (year, month, day) = days_to_date(days);
    let weekday = WEEKDAYS[(days + 4).rem_euclid(7) as usize];
    let month = MONTHS[(month - 1) as usize];
    let clock = local.rem_euclid(86_400);
    format!(
        "{weekday} {month} {day:02} {:02}:{:02}:{:02} {zone} {year}",
        clock / 3600,
        clock / 60 % 60,
        clock % 60
    )
}

/// Format a unix millisecond timestamp as HTTP date (RFC 7231).
fn format_http_date(millis: u64) -> String {
    let secs = millis / 1000;
    let days_since_epoch = secs / 86400;
    let time_of_day = secs % 86400;
    let hours = time_of_day / 3600;
    let minutes = (time_of_day % 3600) / 60;
    let seconds = time_of_day % 60;

    let weekday = ((days_since_epoch + 4) % 7) as usize; // Jan 1 1970 = Thursday (4)

    let (year, month, day) = days_to_date(days_since_epoch as i64);

    format!(
        "{}, {:02} {} {:04} {:02}:{:02}:{:02} GMT",
        WEEKDAYS[weekday],
        day,
        MONTHS[(month - 1) as usize],
        year,
        hours,
        minutes,
        seconds
    )
}

/// Convert days since Unix epoch to (year, month, day).
fn days_to_date(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u32;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = i64::from(yoe) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m, d)
}

/// Parse an RFC 7231 HTTP date (e.g. `"Thu, 01 Jan 1970 00:00:00 GMT"`) into unix milliseconds.
/// Returns `None` for malformed dates. Only supports this one format (IMF-fixdate).
pub(crate) fn parse_http_date(s: &str) -> Option<u64> {
    // Format: "Day, DD Mon YYYY HH:MM:SS GMT"
    let s = s.trim();
    let bytes = s.as_bytes();
    if bytes.len() < 29 || &bytes[bytes.len().checked_sub(3)?..] != b"GMT" {
        return None;
    }

    let day: u32 = std::str::from_utf8(bytes.get(5..7)?).ok()?.parse().ok()?;
    let month_str = std::str::from_utf8(bytes.get(8..11)?).ok()?;
    let year: i64 = std::str::from_utf8(bytes.get(12..16)?).ok()?.parse().ok()?;
    let hours: u64 = std::str::from_utf8(bytes.get(17..19)?).ok()?.parse().ok()?;
    let minutes: u64 = std::str::from_utf8(bytes.get(20..22)?).ok()?.parse().ok()?;
    let seconds: u64 = std::str::from_utf8(bytes.get(23..25)?).ok()?.parse().ok()?;

    let months = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    #[allow(clippy::cast_possible_truncation)]
    let month = months.iter().position(|&m| m == month_str)? as u32 + 1;

    if hours >= 24 || minutes >= 60 || seconds >= 60 || day == 0 || day > 31 || month > 12 {
        return None;
    }

    let days = date_to_days(year, month, day);
    if days < 0 {
        return None;
    }
    let secs = days as u64 * 86400 + hours * 3600 + minutes * 60 + seconds;
    Some(secs * 1000)
}

/// Convert (year, month, day) to days since Unix epoch. Inverse of `days_to_date`.
#[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
fn date_to_days(year: i64, month: u32, day: u32) -> i64 {
    // Civil calendar algorithm (inverse of days_to_date)
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u32;
    let m = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * m + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + i64::from(doe) - 719_468
}

#[cfg(test)]
mod renderer_inventory_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::{
        GetObjectPartResult, GetObjectRangeResult, GetObjectResult, HeadObjectPartResult,
        HeadObjectResult, ListEntry, ListObjectsResult, PutObjectResult,
    };
    use crate::metadata_blob::MetadataBlob;
    use s3_types::{AclGrant, AclGrantee, AclGrants, AclPermission};

    fn system_metadata(headers: &[(&str, &str)]) -> SystemMetadata {
        SystemMetadata::from_headers(headers).expect("test system metadata headers must be valid")
    }

    fn find_header<'a>(resp: &'a S3Response, name: &str) -> Option<&'a str> {
        resp.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    #[test]
    fn malformed_chunked_body_diagnostic_uses_wire_code_and_decoder_cause() {
        let ids = WireResponseIds::new("2VG1X5NNMZ52HKC0", TEST_HOST_ID);
        let source = ServerError::MalformedChunkedBody {
            reason: "invalid chunk size: zz".to_string(),
        };
        let response = S3Response::malformed_chunked_body(&source, &ids);
        let diagnostic = response.error_diagnostic.unwrap();
        assert_eq!(diagnostic.error_code, "IncompleteBody");
        assert_eq!(diagnostic.cause_label, "malformed_chunked_body");
        assert_eq!(
            diagnostic.cause_chain,
            "server_error>malformed_chunked_body"
        );
    }

    // ── format_http_date ──────────────────────────────────────────────

    #[test]
    fn expired_retention_uses_pacific_time_at_dst_boundaries() {
        assert_eq!(
            expired_retention_argument(1),
            "Wed Dec 31 16:00:00 PST 1969"
        );
        for (utc, expected) in [
            ("2025-03-09T09:59:59Z", "Sun Mar 09 01:59:59 PST 2025"),
            ("2025-03-09T10:00:00Z", "Sun Mar 09 03:00:00 PDT 2025"),
            ("2025-11-02T08:59:59Z", "Sun Nov 02 01:59:59 PDT 2025"),
            ("2025-11-02T09:00:00Z", "Sun Nov 02 01:00:00 PST 2025"),
        ] {
            let millis = xml::parse_object_lock_header_timestamp_millis(utc).unwrap();
            assert_eq!(expired_retention_argument(millis), expected);
        }
    }

    #[test]
    fn format_http_date_epoch() {
        assert_eq!(format_http_date(0), "Thu, 01 Jan 1970 00:00:00 GMT");
    }

    #[test]
    fn format_http_date_known_date() {
        // 2024-01-15 12:30:45 UTC
        // seconds: 1705321845, millis: 1705321845000
        assert_eq!(
            format_http_date(1705321845000),
            "Mon, 15 Jan 2024 12:30:45 GMT"
        );
    }

    // ── days_to_date ──────────────────────────────────────────────────

    #[test]
    fn days_to_date_epoch() {
        assert_eq!(days_to_date(0), (1970, 1, 1));
    }

    #[test]
    fn days_to_date_leap_year_feb29() {
        // 2000-02-29 is day 11016 since epoch
        // 2000-01-01 is day 10957, Feb 29 = 10957 + 31 + 28 = 11016
        assert_eq!(days_to_date(11016), (2000, 2, 29));
    }

    #[test]
    fn days_to_date_year_boundary() {
        // 1970-12-31 is day 364
        assert_eq!(days_to_date(364), (1970, 12, 31));
        // 1971-01-01 is day 365
        assert_eq!(days_to_date(365), (1971, 1, 1));
    }

    #[test]
    fn days_to_date_2024_leap() {
        // 2024-02-29 — 2024 is a leap year
        // 2024-01-01 is day 19723
        // Feb 29 = 19723 + 31 + 28 = 19782
        assert_eq!(days_to_date(19782), (2024, 2, 29));
    }

    // ── put_object ────────────────────────────────────────────────────

    #[test]
    fn put_object_response() {
        let result = PutObjectResult {
            etag: "\"abc123\"".to_string(),
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            system_metadata: SystemMetadata::EMPTY,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::put_object(&result);
        assert_eq!(resp.status_code, 200);
        assert_eq!(find_header(&resp, "ETag"), Some("\"abc123\""));
        // version_id=0 means unversioned — no x-amz-version-id header
        assert_eq!(find_header(&resp, "x-amz-version-id"), None);
    }

    #[test]
    fn put_object_response_includes_managed_encryption_header() {
        let result = PutObjectResult {
            etag: "\"abc123\"".to_string(),
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            system_metadata: SystemMetadata::EMPTY,
            managed_encryption: Some(ManagedEncryptionAlgorithm::Aes256),
            lifecycle_expiration: None,
        };
        let resp = S3Response::put_object(&result);
        assert_eq!(
            find_header(&resp, "x-amz-server-side-encryption"),
            Some("AES256")
        );
    }

    #[test]
    fn put_object_response_versioned() {
        let result = PutObjectResult {
            etag: "\"abc123\"".to_string(),
            last_modified: 0,
            version_id: VersionId::from_u64(42),
            bucket_versioning: BucketVersioningState::Enabled,
            system_metadata: SystemMetadata::EMPTY,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::put_object(&result);
        assert_eq!(resp.status_code, 200);
        assert_eq!(find_header(&resp, "ETag"), Some("\"abc123\""));
        assert_eq!(find_header(&resp, "x-amz-version-id"), Some("42"));
    }

    #[test]
    fn put_object_response_suspended_null_omits_version_header() {
        let result = PutObjectResult {
            etag: "\"abc123\"".to_string(),
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Suspended,
            system_metadata: SystemMetadata::EMPTY,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::put_object(&result);
        assert_eq!(find_header(&resp, "x-amz-version-id"), None);
    }

    #[test]
    fn put_object_response_includes_checksum_headers() {
        let mut system_metadata = SystemMetadata::EMPTY;
        system_metadata.set_checksum(
            ChecksumAlgorithm::Crc64nvme,
            Some(ChecksumType::FullObject),
            "AAAAAA==".to_string(),
        );
        let result = PutObjectResult {
            etag: "\"abc123\"".to_string(),
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            system_metadata,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::put_object(&result);
        assert_eq!(
            find_header(&resp, "x-amz-checksum-crc64nvme"),
            Some("AAAAAA==")
        );
        assert_eq!(
            find_header(&resp, "x-amz-checksum-type"),
            Some("FULL_OBJECT")
        );
    }

    #[test]
    fn get_object_attributes_response_matches_aws_header_shape() {
        let resp = S3Response::get_object_attributes(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<GetObjectAttributesResponse xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"></GetObjectAttributesResponse>",
            1_705_321_845_000,
            VersionId::Null,
        );
        assert_eq!(resp.status_code, 200);
        assert_eq!(find_header(&resp, "Content-Length"), Some("146"));
        assert_eq!(
            find_header(&resp, "Last-Modified"),
            Some("Mon, 15 Jan 2024 12:30:45 GMT")
        );
        assert_eq!(find_header(&resp, "Content-Type"), None);
        assert_eq!(find_header(&resp, "x-amz-server-side-encryption"), None);
        assert_eq!(
            std::str::from_utf8(&resp.body).ok(),
            Some(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<GetObjectAttributesResponse xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"></GetObjectAttributesResponse>"
            )
        );
    }

    #[test]
    fn invalid_version_id_error_response_matches_aws_shape() {
        let err = ServerError::InvalidVersionId {
            argument_value: "0".to_string(),
        };
        let resp = S3Response::error(&err, "/bucket/key", TEST_HOST_ID);
        assert_eq!(resp.status_code, 400);
        assert_eq!(find_header(&resp, "Content-Type"), Some("application/xml"));
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert_eq!(
            body,
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <Error>\
             <Code>InvalidArgument</Code>\
             <Message>Invalid version id specified</Message>\
             <ArgumentName>versionId</ArgumentName>\
             <ArgumentValue>0</ArgumentValue>\
             <RequestId>request-id</RequestId>\
             <HostId>host-id</HostId>\
             </Error>"
        );
    }

    #[test]
    fn post_object_response_redirects_with_success_query_params() {
        let result = PutObjectResult {
            etag: "\"abc123\"".to_string(),
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            system_metadata: SystemMetadata::EMPTY,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::post_object(
            &result,
            "my-bucket",
            "folder/my file.txt",
            201,
            Some("https://example.com/success"),
            None,
        );
        assert_eq!(resp.status_code, 303);
        assert_eq!(
            find_header(&resp, "Location"),
            Some(
                "https://example.com/success?bucket=my-bucket&key=folder%2Fmy%20file.txt&etag=%22abc123%22"
            )
        );
        assert_eq!(find_header(&resp, "ETag"), Some("\"abc123\""));
        assert!(resp.body.is_empty());
    }

    #[test]
    fn post_object_response_includes_managed_encryption_header() {
        let result = PutObjectResult {
            etag: "\"abc123\"".to_string(),
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            system_metadata: SystemMetadata::EMPTY,
            managed_encryption: Some(ManagedEncryptionAlgorithm::Aes256),
            lifecycle_expiration: None,
        };
        let resp = S3Response::post_object(
            &result,
            "my-bucket",
            "my-key",
            204,
            None,
            Some("https://s3.us-east-1.amazonaws.com/my-bucket/my-key"),
        );
        assert_eq!(
            find_header(&resp, "x-amz-server-side-encryption"),
            Some("AES256")
        );
        assert_eq!(
            find_header(&resp, "Location"),
            Some("https://s3.us-east-1.amazonaws.com/my-bucket/my-key")
        );
    }

    #[test]
    fn post_object_response_redirect_appends_to_existing_query() {
        let result = PutObjectResult {
            etag: "\"abc123\"".to_string(),
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            system_metadata: SystemMetadata::EMPTY,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::post_object(
            &result,
            "my-bucket",
            "my-key",
            204,
            Some("https://example.com/success?foo=bar"),
            None,
        );
        assert_eq!(resp.status_code, 303);
        assert_eq!(
            find_header(&resp, "Location"),
            Some(
                "https://example.com/success?foo=bar&bucket=my-bucket&key=my-key&etag=%22abc123%22"
            )
        );
    }

    #[test]
    fn post_object_response_ignores_invalid_redirect() {
        let result = PutObjectResult {
            etag: "\"abc123\"".to_string(),
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            system_metadata: SystemMetadata::EMPTY,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::post_object(
            &result,
            "my-bucket",
            "my-key",
            200,
            Some("https://example.com/\n"),
            Some("https://s3.us-east-1.amazonaws.com/my-bucket/my-key"),
        );
        assert_eq!(resp.status_code, 200);
        assert_eq!(find_header(&resp, "Location"), None);
        assert_eq!(find_header(&resp, "ETag"), Some("\"abc123\""));
    }

    #[test]
    fn put_object_response_includes_lifecycle_expiration_header() {
        let result = PutObjectResult {
            etag: "\"abc123\"".to_string(),
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            system_metadata: SystemMetadata::EMPTY,
            managed_encryption: None,
            lifecycle_expiration: Some(LifecycleExpirationHeader {
                expiry_time_millis: 1_705_321_845_000,
                rule_id: Some("expire current".to_string()),
            }),
        };
        let resp = S3Response::put_object(&result);
        assert_eq!(
            find_header(&resp, "x-amz-expiration"),
            Some("expiry-date=\"Mon, 15 Jan 2024 12:30:45 GMT\", rule-id=\"expire%20current\"")
        );
    }

    // ── get_object ────────────────────────────────────────────────────

    #[test]
    fn copy_object_response_suspended_null_includes_version_header() {
        let result = CopyObjectResult {
            etag: "\"abc123\"".to_string(),
            last_modified: 0,
            system_metadata: SystemMetadata::EMPTY,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Suspended,
            copy_source_version_id: Some(VersionId::from_u64(42)),
            managed_encryption: None,
            sse_customer: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::copy_object(&result);
        assert_eq!(find_header(&resp, "x-amz-version-id"), Some("null"));
        assert_eq!(
            find_header(&resp, "x-amz-copy-source-version-id"),
            Some("42")
        );
    }

    #[test]
    fn upload_part_copy_response_includes_source_version_header() {
        let result = UploadPartCopyResult {
            etag: "\"abc123\"".to_string(),
            last_modified: 0,
            copy_source_version_id: Some(VersionId::from_u64(42)),
            checksum: None,
            managed_encryption: None,
            sse_customer: None,
        };
        let resp = S3Response::upload_part_copy(&result);
        assert_eq!(
            find_header(&resp, "x-amz-copy-source-version-id"),
            Some("42")
        );
    }

    #[test]
    fn get_object_response_suspended_null_includes_version_header() {
        let result = GetObjectResult {
            sse_customer: None,
            body: ReadHandle::from_buffered_bytes(Vec::new()),
            metadata: MetadataBlob::new(),
            system_metadata: SystemMetadata::EMPTY,
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"abc123\"".to_string(),
            size: 0,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Suspended,
            tag_count: None,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::get_object(result, GetChecksumMode::Omitted);
        assert_eq!(find_header(&resp, "x-amz-version-id"), Some("null"));
    }

    #[test]
    fn suspended_null_read_variants_include_version_header() {
        let range = GetObjectRangeResult {
            body: ReadHandle::from_buffered_bytes(vec![1]),
            metadata: MetadataBlob::new(),
            system_metadata: SystemMetadata::EMPTY,
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"abc123\"".to_string(),
            size: 1,
            last_modified: 0,
            checksum: crate::coordinator::GetSelectionChecksum::Object,
            range: crate::range::ResolvedRange::Bytes { start: 0, end: 0 },
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Suspended,
            tag_count: None,
            managed_encryption: None,
            sse_customer: None,
            lifecycle_expiration: None,
        };
        let range_response = S3Response::get_object_range(range, GetChecksumMode::Omitted);
        assert_eq!(
            find_header(&range_response, "x-amz-version-id"),
            Some("null")
        );

        let part = GetObjectPartResult {
            body: ReadHandle::from_buffered_bytes(vec![1]),
            metadata: MetadataBlob::new(),
            system_metadata: SystemMetadata::EMPTY,
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"abc123\"".to_string(),
            size: 1,
            part_size: 1,
            last_modified: 0,
            part_start: 0,
            part_end: 0,
            parts_count: None,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Suspended,
            tag_count: None,
            checksum: crate::coordinator::GetSelectionChecksum::Object,
            managed_encryption: None,
            sse_customer: None,
            lifecycle_expiration: None,
        };
        let part_response = S3Response::get_object_part(part, GetChecksumMode::Omitted);
        assert_eq!(
            find_header(&part_response, "x-amz-version-id"),
            Some("null")
        );
        assert_eq!(find_header(&part_response, "x-amz-mp-parts-count"), None);

        let head = HeadObjectResult {
            metadata: MetadataBlob::new(),
            system_metadata: SystemMetadata::EMPTY,
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"abc123\"".to_string(),
            size: 1,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Suspended,
            tag_count: None,
            managed_encryption: None,
            sse_customer: None,
            lifecycle_expiration: None,
        };
        let head_response = S3Response::head_object(&head, None);
        assert_eq!(
            find_header(&head_response, "x-amz-version-id"),
            Some("null")
        );

        let part_head = HeadObjectPartResult {
            metadata: MetadataBlob::new(),
            system_metadata: SystemMetadata::EMPTY,
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"abc123\"".to_string(),
            part_size: 1,
            part_start: 0,
            part_end: 0,
            total_size: 1,
            last_modified: 0,
            parts_count: None,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Suspended,
            tag_count: None,
            checksum: None,
            managed_encryption: None,
            sse_customer: None,
            lifecycle_expiration: None,
        };
        let part_head_response = S3Response::head_object_part(&part_head);
        assert_eq!(
            find_header(&part_head_response, "x-amz-version-id"),
            Some("null")
        );
        assert_eq!(
            find_header(&part_head_response, "x-amz-mp-parts-count"),
            None
        );
    }

    #[test]
    fn get_object_with_content_type() {
        let result = GetObjectResult {
            sse_customer: None,
            body: ReadHandle::from_buffered_bytes(b"hello".to_vec()),
            metadata: MetadataBlob::new(),
            system_metadata: system_metadata(&[("content-type", "text/plain")]),
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"etag\"".into(),
            size: 5,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            tag_count: None,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::get_object(result, GetChecksumMode::Omitted);
        assert_eq!(resp.status_code, 200);
        assert_eq!(find_header(&resp, "Content-Type"), Some("text/plain"));
        assert_eq!(resp.into_test_body_bytes().unwrap(), b"hello");
    }

    #[test]
    fn get_object_default_content_type() {
        let result = GetObjectResult {
            sse_customer: None,
            body: ReadHandle::from_buffered_bytes(b"data".to_vec()),
            metadata: MetadataBlob::new(),
            system_metadata: SystemMetadata::new(),
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"etag\"".into(),
            size: 4,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            tag_count: None,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::get_object(result, GetChecksumMode::Omitted);
        assert_eq!(
            find_header(&resp, "Content-Type"),
            Some("binary/octet-stream")
        );
    }

    #[test]
    fn get_object_with_amz_meta_headers() {
        let result = GetObjectResult {
            sse_customer: None,
            body: ReadHandle::from_buffered_bytes(vec![]),
            metadata: MetadataBlob::from_headers(&[("x-amz-meta-author", "alice")])
                .expect("test metadata headers must be valid"),
            system_metadata: SystemMetadata::new(),
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"e\"".into(),
            size: 0,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            tag_count: None,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::get_object(result, GetChecksumMode::Omitted);
        assert_eq!(find_header(&resp, "x-amz-meta-author"), Some("alice"));
    }

    #[test]
    fn get_object_with_all_standard_metadata() {
        let result = GetObjectResult {
            sse_customer: None,
            body: ReadHandle::from_buffered_bytes(vec![]),
            metadata: MetadataBlob::new(),
            system_metadata: system_metadata(&[
                ("content-type", "text/html"),
                ("content-encoding", "gzip"),
                ("cache-control", "max-age=3600"),
                ("content-disposition", "attachment"),
                ("content-language", "en-US"),
                ("expires", "Thu, 01 Jan 2099 00:00:00 GMT"),
            ]),
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"e\"".into(),
            size: 0,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            tag_count: None,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::get_object(result, GetChecksumMode::Omitted);
        assert_eq!(find_header(&resp, "Content-Type"), Some("text/html"));
        assert_eq!(find_header(&resp, "Content-Encoding"), Some("gzip"));
        assert_eq!(find_header(&resp, "Cache-Control"), Some("max-age=3600"));
        assert_eq!(
            find_header(&resp, "Content-Disposition"),
            Some("attachment")
        );
        assert_eq!(find_header(&resp, "Content-Language"), Some("en-US"));
        assert_eq!(
            find_header(&resp, "Expires"),
            Some("Thu, 01 Jan 2099 00:00:00 GMT")
        );
    }

    #[test]
    fn get_object_emits_website_redirect_location_header() {
        let result = GetObjectResult {
            sse_customer: None,
            body: ReadHandle::from_buffered_bytes(vec![]),
            metadata: MetadataBlob::new(),
            system_metadata: system_metadata(&[(
                "x-amz-website-redirect-location",
                "/docs/get.html",
            )]),
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"e\"".into(),
            size: 0,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            tag_count: None,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::get_object(result, GetChecksumMode::Omitted);
        assert_eq!(
            find_header(&resp, "x-amz-website-redirect-location"),
            Some("/docs/get.html")
        );
    }

    #[test]
    fn get_object_checksum_type_with_checksum_mode_enabled() {
        let result = GetObjectResult {
            sse_customer: None,
            body: ReadHandle::from_buffered_bytes(vec![]),
            metadata: MetadataBlob::new(),
            system_metadata: system_metadata(&[
                ("x-amz-checksum-crc32", "AAAAAA=="),
                ("x-amz-checksum-type", "FULL_OBJECT"),
            ]),
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"e\"".into(),
            size: 0,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            tag_count: None,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::get_object(result, GetChecksumMode::Enabled);
        assert_eq!(find_header(&resp, "x-amz-checksum-crc32"), Some("AAAAAA=="));
        assert_eq!(
            find_header(&resp, "x-amz-checksum-type"),
            Some("FULL_OBJECT")
        );
    }

    #[test]
    fn get_object_checksum_type_omitted_without_checksum_mode() {
        let result = GetObjectResult {
            sse_customer: None,
            body: ReadHandle::from_buffered_bytes(vec![]),
            metadata: MetadataBlob::new(),
            system_metadata: system_metadata(&[
                ("x-amz-checksum-crc32", "AAAAAA=="),
                ("x-amz-checksum-type", "FULL_OBJECT"),
            ]),
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"e\"".into(),
            size: 0,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            tag_count: None,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::get_object(result, GetChecksumMode::Omitted);
        assert_eq!(find_header(&resp, "x-amz-checksum-crc32"), None);
        assert_eq!(find_header(&resp, "x-amz-checksum-type"), None);
    }

    #[test]
    fn get_object_emits_object_lock_headers() {
        let result = GetObjectResult {
            sse_customer: None,
            body: ReadHandle::from_buffered_bytes(vec![]),
            metadata: MetadataBlob::new(),
            system_metadata: SystemMetadata::new(),
            object_lock: s3_types::ObjectLockState {
                retention: Some(
                    ObjectRetention::new(s3_types::ObjectLockMode::Governance, 1_775_001_600_000)
                        .unwrap(),
                ),
                legal_hold: s3_types::StoredLegalHoldStatus::On,
            },
            etag: "\"e\"".into(),
            size: 0,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            tag_count: None,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::get_object(result, GetChecksumMode::Omitted);
        assert_eq!(
            find_header(&resp, "x-amz-object-lock-mode"),
            Some("GOVERNANCE")
        );
        assert_eq!(
            find_header(&resp, "x-amz-object-lock-retain-until-date"),
            Some("2026-04-01T00:00:00Z")
        );
        assert_eq!(
            find_header(&resp, "x-amz-object-lock-legal-hold"),
            Some("ON")
        );
    }

    #[test]
    fn get_object_response_includes_lifecycle_expiration_without_rule_id() {
        let result = GetObjectResult {
            sse_customer: None,
            body: ReadHandle::from_buffered_bytes(b"hello".to_vec()),
            metadata: MetadataBlob::new(),
            system_metadata: SystemMetadata::new(),
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"etag\"".into(),
            size: 5,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            tag_count: None,
            managed_encryption: None,
            lifecycle_expiration: Some(LifecycleExpirationHeader {
                expiry_time_millis: 1_705_321_845_000,
                rule_id: None,
            }),
        };
        let resp = S3Response::get_object(result, GetChecksumMode::Omitted);
        assert_eq!(
            find_header(&resp, "x-amz-expiration"),
            Some("expiry-date=\"Mon, 15 Jan 2024 12:30:45 GMT\"")
        );
    }

    // ── head_object ───────────────────────────────────────────────────

    #[test]
    fn head_object_response() {
        let result = HeadObjectResult {
            sse_customer: None,
            metadata: MetadataBlob::new(),
            system_metadata: system_metadata(&[("content-type", "image/png")]),
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"etag\"".into(),
            size: 1024,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            tag_count: None,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::head_object(&result, None);
        assert_eq!(resp.status_code, 200);
        assert_eq!(find_header(&resp, "ETag"), Some("\"etag\""));
        assert_eq!(find_header(&resp, "Content-Length"), Some("1024"));
        assert_eq!(find_header(&resp, "Content-Type"), Some("image/png"));
        assert!(resp.body.is_empty());
    }

    #[test]
    fn head_object_default_content_type() {
        let result = HeadObjectResult {
            sse_customer: None,
            metadata: MetadataBlob::new(),
            system_metadata: SystemMetadata::new(),
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"e\"".into(),
            size: 0,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            tag_count: None,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::head_object(&result, None);
        assert_eq!(
            find_header(&resp, "Content-Type"),
            Some("binary/octet-stream")
        );
    }

    #[test]
    fn head_object_with_encoding_and_cache() {
        let result = HeadObjectResult {
            sse_customer: None,
            metadata: MetadataBlob::new(),
            system_metadata: system_metadata(&[
                ("content-encoding", "br"),
                ("cache-control", "no-cache"),
            ]),
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"e\"".into(),
            size: 10,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            tag_count: None,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::head_object(&result, None);
        assert_eq!(find_header(&resp, "Content-Encoding"), Some("br"));
        assert_eq!(find_header(&resp, "Cache-Control"), Some("no-cache"));
    }

    #[test]
    fn head_object_emits_website_redirect_location_header() {
        let result = HeadObjectResult {
            sse_customer: None,
            metadata: MetadataBlob::new(),
            system_metadata: system_metadata(&[(
                "x-amz-website-redirect-location",
                "/docs/head.html",
            )]),
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"e\"".into(),
            size: 10,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            tag_count: None,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::head_object(&result, None);
        assert_eq!(
            find_header(&resp, "x-amz-website-redirect-location"),
            Some("/docs/head.html")
        );
    }

    #[test]
    fn head_object_with_amz_meta() {
        let result = HeadObjectResult {
            sse_customer: None,
            metadata: MetadataBlob::from_headers(&[("x-amz-meta-tag", "value")])
                .expect("test metadata headers must be valid"),
            system_metadata: SystemMetadata::new(),
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"e\"".into(),
            size: 0,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            tag_count: None,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::head_object(&result, None);
        assert_eq!(find_header(&resp, "x-amz-meta-tag"), Some("value"));
    }

    #[test]
    fn head_object_checksum_type_with_checksum_mode_enabled() {
        let result = HeadObjectResult {
            sse_customer: None,
            metadata: MetadataBlob::new(),
            system_metadata: system_metadata(&[
                ("x-amz-checksum-crc32", "AAAAAA=="),
                ("x-amz-checksum-type", "COMPOSITE"),
            ]),
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"e\"".into(),
            size: 0,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            tag_count: None,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::head_object(&result, Some("ENABLED"));
        assert_eq!(find_header(&resp, "x-amz-checksum-crc32"), Some("AAAAAA=="));
        assert_eq!(find_header(&resp, "x-amz-checksum-type"), Some("COMPOSITE"));
    }

    #[test]
    fn head_object_checksum_type_omitted_without_checksum_mode() {
        let result = HeadObjectResult {
            sse_customer: None,
            metadata: MetadataBlob::new(),
            system_metadata: system_metadata(&[
                ("x-amz-checksum-crc32", "AAAAAA=="),
                ("x-amz-checksum-type", "COMPOSITE"),
            ]),
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"e\"".into(),
            size: 0,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            tag_count: None,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::head_object(&result, None);
        assert_eq!(find_header(&resp, "x-amz-checksum-crc32"), None);
        assert_eq!(find_header(&resp, "x-amz-checksum-type"), None);
    }

    #[test]
    fn head_object_emits_object_lock_headers_and_omits_never_set_legal_hold() {
        let result = HeadObjectResult {
            sse_customer: None,
            metadata: MetadataBlob::new(),
            system_metadata: SystemMetadata::new(),
            object_lock: s3_types::ObjectLockState {
                retention: Some(
                    ObjectRetention::new(s3_types::ObjectLockMode::Compliance, 1_775_001_600_000)
                        .unwrap(),
                ),
                legal_hold: s3_types::StoredLegalHoldStatus::NotSet,
            },
            etag: "\"e\"".into(),
            size: 0,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            tag_count: None,
            managed_encryption: None,
            lifecycle_expiration: None,
        };
        let resp = S3Response::head_object(&result, None);
        assert_eq!(
            find_header(&resp, "x-amz-object-lock-mode"),
            Some("COMPLIANCE")
        );
        assert_eq!(
            find_header(&resp, "x-amz-object-lock-retain-until-date"),
            Some("2026-04-01T00:00:00Z")
        );
        assert_eq!(find_header(&resp, "x-amz-object-lock-legal-hold"), None);
    }

    #[test]
    fn head_object_response_includes_lifecycle_expiration_header() {
        let result = HeadObjectResult {
            sse_customer: None,
            metadata: MetadataBlob::new(),
            system_metadata: SystemMetadata::new(),
            object_lock: s3_types::ObjectLockState::default(),
            etag: "\"e\"".into(),
            size: 0,
            last_modified: 0,
            version_id: VersionId::Null,
            bucket_versioning: BucketVersioningState::Disabled,
            tag_count: None,
            managed_encryption: None,
            lifecycle_expiration: Some(LifecycleExpirationHeader {
                expiry_time_millis: 1_705_321_845_000,
                rule_id: Some("expire/head".to_string()),
            }),
        };
        let resp = S3Response::head_object(&result, None);
        assert_eq!(
            find_header(&resp, "x-amz-expiration"),
            Some("expiry-date=\"Mon, 15 Jan 2024 12:30:45 GMT\", rule-id=\"expire%2Fhead\"")
        );
    }

    // ── delete_object ─────────────────────────────────────────────────

    #[test]
    fn delete_object_response() {
        use crate::coordinator::DeleteObjectResult;
        let result = DeleteObjectResult {
            version_id: None,
            delete_marker: false,
        };
        let resp = S3Response::delete_object(&result);
        assert_eq!(resp.status_code, 204);
        // version_id=0 means unversioned — no x-amz-version-id header
        assert_eq!(find_header(&resp, "x-amz-version-id"), None);
        assert!(resp.body.is_empty());
    }

    #[test]
    fn delete_object_versioned_with_marker() {
        use crate::coordinator::DeleteObjectResult;
        let result = DeleteObjectResult {
            version_id: Some(VersionId::from_u64(5)),
            delete_marker: true,
        };
        let resp = S3Response::delete_object(&result);
        assert_eq!(resp.status_code, 204);
        assert_eq!(find_header(&resp, "x-amz-version-id"), Some("5"));
        assert_eq!(find_header(&resp, "x-amz-delete-marker"), Some("true"));
    }

    #[test]
    fn delete_object_suspended_null_marker_includes_null_version() {
        use crate::coordinator::DeleteObjectResult;
        let result = DeleteObjectResult {
            version_id: Some(VersionId::Null),
            delete_marker: true,
        };
        let resp = S3Response::delete_object(&result);
        assert_eq!(resp.status_code, 204);
        assert_eq!(find_header(&resp, "x-amz-version-id"), Some("null"));
        assert_eq!(find_header(&resp, "x-amz-delete-marker"), Some("true"));
    }

    #[test]
    fn head_delete_marker_method_not_allowed_response() {
        let resp =
            S3Response::delete_marker_method_not_allowed(VersionId::from_u64(5), 1_705_321_845_000);
        assert_eq!(resp.status_code, 405);
        assert_eq!(find_header(&resp, "Allow"), Some("DELETE"));
        assert_eq!(find_header(&resp, "x-amz-delete-marker"), Some("true"));
        assert_eq!(find_header(&resp, "x-amz-version-id"), Some("5"));
        assert_eq!(
            find_header(&resp, "Last-Modified"),
            Some("Mon, 15 Jan 2024 12:30:45 GMT")
        );
        assert!(resp.body.is_empty());
    }

    // ── create_bucket ─────────────────────────────────────────────────

    #[test]
    fn create_bucket_response() {
        let resp = S3Response::create_bucket("my-bucket");
        assert_eq!(resp.status_code, 200);
        assert_eq!(find_header(&resp, "Location"), Some("/my-bucket"));
    }

    // ── delete_bucket ─────────────────────────────────────────────────

    #[test]
    fn delete_bucket_response() {
        let resp = S3Response::delete_bucket();
        assert_eq!(resp.status_code, 204);
    }

    #[test]
    fn get_bucket_object_lock_configuration_response() {
        let resp = S3Response::get_bucket_object_lock_configuration(BucketObjectLockConfig {
            enabled: true,
            default_retention: Some(s3_types::ObjectLockDefaultRetention {
                mode: s3_types::ObjectLockMode::Governance,
                period: s3_types::RetentionPeriod::days(1).unwrap(),
            }),
        });
        assert_eq!(resp.status_code, 200);
        assert_eq!(find_header(&resp, "Content-Type"), None);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("<ObjectLockEnabled>Enabled</ObjectLockEnabled>"));
        assert!(body.contains("<Days>1</Days>"));
    }

    #[test]
    fn get_object_retention_response() {
        let resp = S3Response::get_object_retention(Some(
            ObjectRetention::new(s3_types::ObjectLockMode::Governance, 1_775_001_600_000).unwrap(),
        ));
        assert_eq!(resp.status_code, 200);
        assert_eq!(find_header(&resp, "Content-Type"), None);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("<Retention"));
        assert!(body.contains("<Mode>GOVERNANCE</Mode>"));
    }

    #[test]
    fn get_object_legal_hold_response() {
        let resp = S3Response::get_object_legal_hold(Some(LegalHoldStatus::On));
        assert_eq!(resp.status_code, 200);
        assert_eq!(find_header(&resp, "Content-Type"), None);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("<LegalHold"));
        assert!(body.contains("<Status>ON</Status>"));
    }

    // ── head_bucket ───────────────────────────────────────────────────

    #[test]
    fn head_bucket_response() {
        let info = BucketSummary {
            name: storage::BucketName::try_from("bbb").unwrap(),
            owner_principal: "owner".into(),
            owner_canonical_id: CanonicalUserId::from_principal("owner"),
            created_at: 0,
            acl_grants: AclGrants::default(),
            versioning: BucketVersioningState::Disabled,
            object_lock: s3_types::BucketObjectLockConfig::default(),
            public_read: false,
            public_write: false,
            public_access_block: None,
            ownership_controls: None,
            bucket_policy_present: false,
            bucket_policy_public: false,
            bucket_policy_generation: 0,
            bucket_lifecycle_present: false,
            bucket_lifecycle_generation: 0,
            multipart_upload_id_authority: storage::MultipartUploadIdAuthority::for_test(),
            bucket_abac_enabled: false,
            encryption: EffectiveBucketEncryptionConfig::default(),
        };
        let resp = S3Response::head_bucket(&info, "us-west-2");
        assert_eq!(resp.status_code, 200);
        assert_eq!(find_header(&resp, "Content-Type"), Some("application/xml"));
        assert_eq!(
            find_header(&resp, "x-amz-access-point-alias"),
            Some("false")
        );
        assert_eq!(
            find_header(&resp, "x-amz-bucket-arn"),
            Some("arn:aws:s3:::bbb")
        );
        assert_eq!(find_header(&resp, "x-amz-bucket-region"), Some("us-west-2"));
        assert_eq!(find_header(&resp, "Content-Length"), None);
        assert!(resp.body.is_empty());
        assert!(resp.stream.is_none());
    }

    #[test]
    fn wrong_region_error_response_includes_bucket_region_hint() {
        let err = ServerError::WrongRegion {
            provided_region: "us-east-1".to_string(),
            expected_region: "us-west-2".to_string(),
            bucket_region_header: true,
        };
        let resp = S3Response::error(&err, "/bucket/key", TEST_HOST_ID);
        assert_eq!(resp.status_code, 400);
        assert_eq!(find_header(&resp, "x-amz-bucket-region"), Some("us-west-2"));
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("<Code>AuthorizationHeaderMalformed</Code>"));
        assert!(body.contains("<Region>us-west-2</Region>"));
        assert!(body.contains("expecting 'us-west-2'"));
        assert!(body.contains("<HostId>"));
        assert!(!body.contains("<Resource>"));
    }

    #[test]
    fn header_credential_region_error_response_has_wrong_region_body_without_bucket_hint() {
        let err = ServerError::Auth(auth::AuthError::InvalidHeaderCredentialRegion {
            provided_region: "us-east-1".to_string(),
            expected_region: "us-west-2".to_string(),
        });
        let resp = S3Response::error(&err, "/", TEST_HOST_ID);
        assert_eq!(resp.status_code, 400);
        assert_eq!(find_header(&resp, "x-amz-bucket-region"), None);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("<Code>AuthorizationHeaderMalformed</Code>"));
        assert!(body.contains("<Region>us-west-2</Region>"));
        assert!(body.contains("the region 'us-east-1' is wrong; expecting 'us-west-2'"));
        assert!(!body.contains("<Resource>"));
    }

    #[test]
    fn header_credential_service_error_response_has_exact_body_without_region() {
        let err = ServerError::Auth(auth::AuthError::InvalidHeaderCredentialService {
            provided_service: "sts".to_string(),
            expected_service: "s3".to_string(),
        });
        let resp = S3Response::error(&err, "/", TEST_HOST_ID);
        assert_eq!(resp.status_code, 400);
        assert_eq!(find_header(&resp, "x-amz-bucket-region"), None);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert_eq!(
            body,
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <Error>\
             <Code>AuthorizationHeaderMalformed</Code>\
             <Message>The authorization header is malformed; incorrect service \"sts\". This endpoint belongs to \"s3\".</Message>\
             <RequestId>request-id</RequestId>\
             <HostId>host-id</HostId>\
             </Error>"
        );
    }

    #[test]
    fn invalid_access_key_error_response_echoes_key_with_exact_aws_shape() {
        let err = ServerError::Auth(auth::AuthError::UnknownAccessKey {
            access_key_id: "ARGS0123456789ABCDEFGHIJ".to_string(),
        });
        let resp = S3Response::error(&err, "/", TEST_HOST_ID);
        assert_eq!(resp.status_code, 403);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert_eq!(
            body,
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <Error>\
             <Code>InvalidAccessKeyId</Code>\
             <Message>The AWS Access Key Id you provided does not exist in our records.</Message>\
             <AWSAccessKeyId>ARGS0123456789ABCDEFGHIJ</AWSAccessKeyId>\
             <RequestId>request-id</RequestId>\
             <HostId>host-id</HostId>\
             </Error>"
        );
    }

    #[test]
    fn invalid_bucket_namespace_error_response_includes_bucket_namespace() {
        let err = ServerError::InvalidBucketNamespace {
            reason: "namespace mismatch".to_string(),
            bucket_namespace: "bucket-111122223333-us-east-1-an".to_string(),
        };
        let resp = S3Response::error(&err, "/bucket", TEST_HOST_ID);
        assert_eq!(resp.status_code, 400);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("<Code>InvalidBucketNamespace</Code>"));
        assert!(body.contains("<Message>namespace mismatch</Message>"));
        assert!(
            body.contains("<BucketNamespace>bucket-111122223333-us-east-1-an</BucketNamespace>")
        );
        assert!(body.contains("<HostId>"));
    }

    #[test]
    fn namespace_header_error_response_includes_aws_header_fields() {
        let err = ServerError::GlobalNamespaceHeaderRejectedForAccountRegionalBucket {
            bucket: "bucket-111122223333-us-east-1-an".to_string(),
        };
        let resp = S3Response::error(&err, "/bucket", TEST_HOST_ID);
        assert_eq!(resp.status_code, 400);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("<Code>InvalidNamespaceHeader</Code>"));
        assert!(body.contains(
            "<Message>The requested bucket is an account-regional namespace bucket, but the provided x-amz-bucket-namespace header value is global."
        ));
        assert!(body.contains("<Header>global</Header>"));
        assert!(body.contains("<HeaderValue>bucket-111122223333-us-east-1-an</HeaderValue>"));
        assert!(body.contains("<HostId>"));
    }

    #[test]
    fn unexpected_security_token_error_response_matches_aws_shape() {
        let err = ServerError::Auth(auth::AuthError::UnexpectedSecurityToken {
            token: "bad-token-causes-400".to_string(),
        });
        let resp = S3Response::error(&err, "/bucket/key", TEST_HOST_ID);
        assert_eq!(resp.status_code, 400);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("<Code>InvalidToken</Code>"));
        assert!(body
            .contains("<Message>The provided token is malformed or otherwise invalid.</Message>"));
        assert!(body.contains("<Token-0>bad-token-causes-400</Token-0>"));
    }

    #[test]
    fn duplicate_expired_session_token_response_matches_exact_aws_shape() {
        let err = ServerError::Auth(auth::AuthError::ExpiredSessionToken {
            tokens: vec!["expired-token".to_string(), "expired-token".to_string()],
        });
        let resp = S3Response::error(&err, "/", TEST_HOST_ID);
        assert_eq!(resp.status_code, 400);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert_eq!(
            body,
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <Error>\
             <Code>ExpiredToken</Code>\
             <Message>The provided token has expired.</Message>\
             <Token-0>expired-token</Token-0>\
             <Token-1>expired-token</Token-1>\
             <RequestId>request-id</RequestId>\
             <HostId>host-id</HostId>\
             </Error>"
        );
    }

    #[test]
    fn get_bucket_location_response_uses_legacy_us_east_1_null() {
        let resp = S3Response::get_bucket_location("us-east-1");
        assert_eq!(resp.status_code, 200);
        assert_eq!(find_header(&resp, "Content-Type"), Some("application/xml"));
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("<LocationConstraint"));
        assert!(body.contains("/>"));
        assert!(!body.contains(">us-east-1<"));
    }

    #[test]
    fn get_bucket_location_response_uses_current_eu_west_1_name() {
        let resp = S3Response::get_bucket_location("eu-west-1");
        assert_eq!(resp.status_code, 200);
        assert_eq!(find_header(&resp, "Content-Type"), Some("application/xml"));
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains(">eu-west-1</LocationConstraint>"));
    }

    // ── list_buckets ──────────────────────────────────────────────────

    #[test]
    fn list_buckets_response() {
        let buckets = vec![BucketSummary {
            name: storage::BucketName::try_from("test-bucket").unwrap(),
            owner_principal: "owner".into(),
            owner_canonical_id: CanonicalUserId::from_principal("owner"),
            created_at: 1000,
            acl_grants: AclGrants::default(),
            versioning: BucketVersioningState::Disabled,
            object_lock: s3_types::BucketObjectLockConfig::default(),
            public_read: false,
            public_write: false,
            public_access_block: None,
            ownership_controls: None,
            bucket_policy_present: false,
            bucket_policy_public: false,
            bucket_policy_generation: 0,
            bucket_lifecycle_present: false,
            bucket_lifecycle_generation: 0,
            multipart_upload_id_authority: storage::MultipartUploadIdAuthority::for_test(),
            bucket_abac_enabled: false,
            encryption: EffectiveBucketEncryptionConfig::default(),
        }];
        let owner_canonical_id = CanonicalUserId::from_principal("owner");
        let resp = S3Response::list_buckets(&buckets, &owner_canonical_id, "us-east-1", None);
        assert_eq!(resp.status_code, 200);
        assert_eq!(find_header(&resp, "Content-Type"), Some("application/xml"));
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("<?xml"));
        assert!(body.contains("test-bucket"));
        assert!(body.contains("ListAllMyBucketsResult"));
        assert!(body.contains(owner_canonical_id.as_str()));
        assert!(!body.contains("<DisplayName>"));
    }

    #[test]
    fn bucket_lifecycle_responses() {
        let put = S3Response::put_bucket_lifecycle();
        assert_eq!(put.status_code, 200);
        assert!(put.body.is_empty());

        let get = S3Response::get_bucket_lifecycle(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><LifecycleConfiguration/>",
        );
        assert_eq!(get.status_code, 200);
        assert_eq!(find_header(&get, "Content-Type"), None);
        assert_eq!(
            find_header(&get, "x-amz-transition-default-minimum-object-size"),
            None,
            "transition default must stay unset until transitions are implemented"
        );

        let delete = S3Response::delete_bucket_lifecycle();
        assert_eq!(delete.status_code, 204);
        assert!(delete.body.is_empty());
    }

    #[test]
    fn create_multipart_upload_response_includes_lifecycle_abort_headers() {
        let upload_id = UploadId::for_test("lifecycle-response");
        let resp = S3Response::create_multipart_upload(
            "bucket",
            "key",
            &upload_id,
            CreateMultipartUploadResponseContext {
                managed_encryption: None,
                checksum_algorithm: Some(ChecksumAlgorithm::Sha256),
                checksum_type: Some(ChecksumType::FullObject),
                lifecycle_abort: Some(&LifecycleAbortHeaders {
                    abort_time_millis: 1_705_321_845_000,
                    rule_id: Some("abort upload".to_string()),
                }),
                sse_customer: None,
            },
        );
        assert_eq!(
            find_header(&resp, "x-amz-abort-date"),
            Some("Mon, 15 Jan 2024 12:30:45 GMT")
        );
        assert_eq!(
            find_header(&resp, "x-amz-abort-rule-id"),
            Some("abort%20upload")
        );
        assert_eq!(find_header(&resp, "Content-Type"), None);
        assert_eq!(find_header(&resp, "Content-Length"), None);
        assert_eq!(
            find_header(&resp, "x-amz-checksum-algorithm"),
            Some("SHA256")
        );
        assert_eq!(
            find_header(&resp, "x-amz-checksum-type"),
            Some("FULL_OBJECT")
        );
    }

    #[test]
    fn create_multipart_upload_response_includes_managed_encryption_header() {
        let upload_id = UploadId::for_test("managed-encryption-response");
        let resp = S3Response::create_multipart_upload(
            "bucket",
            "key",
            &upload_id,
            CreateMultipartUploadResponseContext {
                managed_encryption: Some(ManagedEncryptionAlgorithm::Aes256),
                checksum_algorithm: None,
                checksum_type: None,
                lifecycle_abort: None,
                sse_customer: None,
            },
        );
        assert_eq!(
            find_header(&resp, "x-amz-server-side-encryption"),
            Some("AES256")
        );
    }

    #[test]
    fn list_parts_response_includes_lifecycle_abort_headers() {
        let resp = S3Response::list_parts(
            "bucket",
            "key",
            "upload-1",
            None,
            1000,
            &xml::RenderedCanonicalUser {
                canonical_id: CanonicalUserId::from_principal("owner"),
                display_name: None,
            },
            &xml::RenderedCanonicalUser {
                canonical_id: CanonicalUserId::from_principal("owner"),
                display_name: None,
            },
            &ListPartsResult {
                parts: Vec::new(),
                is_truncated: false,
                next_part_number_marker: None,
                owner: crate::coordinator::OwnerIdentity {
                    principal: "owner".to_string(),
                    canonical_id: CanonicalUserId::from_principal("owner"),
                },
                initiator: crate::coordinator::OwnerIdentity {
                    principal: "owner".to_string(),
                    canonical_id: CanonicalUserId::from_principal("owner"),
                },
                checksum_algorithm: None,
                checksum_type: None,
                lifecycle_abort: Some(LifecycleAbortHeaders {
                    abort_time_millis: 1_705_321_845_000,
                    rule_id: Some("abort upload".to_string()),
                }),
            },
        );
        assert_eq!(
            find_header(&resp, "x-amz-abort-date"),
            Some("Mon, 15 Jan 2024 12:30:45 GMT")
        );
        assert_eq!(
            find_header(&resp, "x-amz-abort-rule-id"),
            Some("abort%20upload")
        );
        assert_eq!(find_header(&resp, "Content-Type"), Some("application/xml"));
        assert_eq!(find_header(&resp, "Content-Length"), None);
    }

    #[test]
    fn complete_multipart_upload_response_includes_lifecycle_expiration_header() {
        let resp = S3Response::complete_multipart_upload(
            "bucket",
            "key",
            "us-east-1",
            &CompleteMultipartUploadResult {
                etag: "\"etag\"".to_string(),
                version_id: VersionId::Null,
                managed_encryption: None,
                checksum_algorithm: None,
                checksum_type: None,
                checksum_value: None,
                lifecycle_expiration: Some(LifecycleExpirationHeader {
                    expiry_time_millis: 1_705_321_845_000,
                    rule_id: Some("complete".to_string()),
                }),
            },
        );
        assert_eq!(
            find_header(&resp, "x-amz-expiration"),
            Some("expiry-date=\"Mon, 15 Jan 2024 12:30:45 GMT\", rule-id=\"complete\"")
        );
        assert_eq!(find_header(&resp, "Content-Type"), Some("application/xml"));
        assert_eq!(find_header(&resp, "Content-Length"), None);
        assert_eq!(find_header(&resp, "x-amz-checksum-algorithm"), None);
        assert_eq!(find_header(&resp, "x-amz-checksum-type"), None);
    }

    #[test]
    fn get_bucket_policy_status_response() {
        let resp = S3Response::get_bucket_policy_status(true);
        assert_eq!(resp.status_code, 200);
        assert_eq!(find_header(&resp, "Content-Type"), Some("application/xml"));
        let body = String::from_utf8(resp.body).unwrap();
        assert!(body.contains("<PolicyStatus"));
        assert!(body.contains("<IsPublic>true</IsPublic>"));
    }

    // ── list_objects_v2 ───────────────────────────────────────────────

    #[test]
    fn list_objects_v2_response() {
        let result = ListObjectsResult {
            objects: vec![ListEntry {
                key: "key1".into(),
                size: 42,
                etag: "\"etag1\"".into(),
                last_modified: 0,
                checksum_algorithm: Some(ChecksumAlgorithm::Crc32),
                checksum_type: Some(ChecksumType::FullObject),
            }],
            common_prefixes: vec![],
            is_truncated: false,
            next_continuation_token: None,
            owner_principal: "owner".into(),
            owner_canonical_id: CanonicalUserId::from_principal("owner"),
        };
        let resp = S3Response::list_objects_v2(
            "bucket",
            "us-east-1",
            Some("pre"),
            None,
            None,
            None,
            None,
            true,
            1000,
            &result,
        );
        assert_eq!(resp.status_code, 200);
        assert_eq!(find_header(&resp, "Content-Type"), Some("application/xml"));
        assert_eq!(find_header(&resp, "Content-Length"), None);
        assert_eq!(find_header(&resp, "x-amz-bucket-region"), Some("us-east-1"));
        assert!(resp.body.is_empty());
        assert!(resp.stream.is_some());
    }

    // ── list_objects_v1 ───────────────────────────────────────────────

    #[test]
    fn list_objects_v1_response() {
        let result = ListObjectsResult {
            objects: vec![ListEntry {
                key: "key1".into(),
                size: 42,
                etag: "\"etag1\"".into(),
                last_modified: 0,
                checksum_algorithm: Some(ChecksumAlgorithm::Crc32),
                checksum_type: Some(ChecksumType::FullObject),
            }],
            common_prefixes: vec![],
            is_truncated: false,
            next_continuation_token: None,
            owner_principal: "owner".into(),
            owner_canonical_id: CanonicalUserId::from_principal("owner"),
        };
        let resp = S3Response::list_objects_v1(
            "bucket",
            "us-east-1",
            Some("pre"),
            None,
            None,
            None,
            1000,
            &result,
        );
        assert_eq!(resp.status_code, 200);
        assert_eq!(find_header(&resp, "Content-Type"), Some("application/xml"));
        assert_eq!(find_header(&resp, "Content-Length"), None);
        assert_eq!(find_header(&resp, "x-amz-bucket-region"), Some("us-east-1"));
        assert!(resp.body.is_empty());
        assert!(resp.stream.is_some());
    }

    #[test]
    fn get_bucket_acl_response_uses_canonical_owner_id() {
        let owner_canonical_id = CanonicalUserId::from_principal("owner");
        let result = GetBucketAclResult {
            owner_principal: "owner".into(),
            owner_canonical_id: owner_canonical_id.clone(),
            acl_grants: AclGrants::new(vec![
                AclGrant::new(
                    AclGrantee::CanonicalUser(owner_canonical_id.clone()),
                    AclPermission::FullControl,
                ),
                AclGrant::new(AclGrantee::AllUsers, AclPermission::Read),
            ]),
        };
        let grants = vec![
            xml::RenderedAclGrant {
                grantee: AclGrantee::CanonicalUser(owner_canonical_id.clone()),
                permission: AclPermission::FullControl,
                display_name: Some("owner".to_string()),
            },
            xml::RenderedAclGrant {
                grantee: AclGrantee::AllUsers,
                permission: AclPermission::Read,
                display_name: None,
            },
        ];
        let resp = S3Response::get_bucket_acl(&result, "owner", &grants);
        assert_eq!(resp.status_code, 200);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains(owner_canonical_id.as_str()));
        assert!(!body.contains("<DisplayName>"));
    }

    // ── error ─────────────────────────────────────────────────────────

    #[test]
    fn error_response_404() {
        let err = ServerError::BucketNotFound { name: "b".into() };
        let resp = S3Response::error(&err, "/b", TEST_HOST_ID);
        assert_eq!(resp.status_code, 404);
        assert_eq!(find_header(&resp, "Content-Type"), Some("application/xml"));
        assert_eq!(find_header(&resp, "Content-Length"), None);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("NoSuchBucket"));
    }

    #[test]
    fn error_response_no_such_upload_uses_aws_shape() {
        let err = ServerError::NoSuchUpload {
            upload_id: "abc".into(),
        };
        let resp = S3Response::error(&err, "/bucket/key", TEST_HOST_ID);
        assert_eq!(resp.status_code, 404);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("<Code>NoSuchUpload</Code>"));
        assert!(body.contains(
            "<Message>The specified upload does not exist. The upload ID may be invalid, or the upload may have been aborted or completed.</Message>"
        ));
        assert!(body.contains("<UploadId>abc</UploadId>"));
    }

    #[test]
    fn complete_multipart_empty_if_match_error_matches_aws_shape() {
        let resp = S3Response::error(
            &ServerError::CompleteMultipartEmptyIfMatch,
            "/bucket/key",
            TEST_HOST_ID,
        );
        assert_eq!(resp.status_code, 400);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert_eq!(
            body,
            "<Error><Code>InvalidArgument</Code>\
             <Message>The value provided for the If-Match query parameter cannot be empty for this API.</Message>\
             <ArgumentName>If-Match</ArgumentName>\
             <RequestId>request-id</RequestId><HostId>host-id</HostId></Error>"
        );
    }

    #[test]
    fn complete_multipart_if_none_match_error_matches_aws_shape() {
        let resp = S3Response::error(
            &ServerError::CompleteMultipartIfNoneMatchNotImplemented,
            "/bucket/key",
            TEST_HOST_ID,
        );
        assert_eq!(resp.status_code, 501);
        assert_eq!(find_header(&resp, "Cache-Control"), Some("no-store"));
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert_eq!(
            body,
            "<Error><Code>NotImplemented</Code>\
             <Message>A header you provided implies functionality that is not implemented</Message>\
             <Header>If-None-Match</Header>\
             <additionalMessage>We don't accept the provided value of If-None-Match header for this API</additionalMessage>\
             <RequestId>request-id</RequestId><HostId>host-id</HostId></Error>"
        );
    }

    #[test]
    fn complete_multipart_invalid_expected_size_error_matches_aws_shape() {
        let resp = S3Response::error(
            &ServerError::CompleteMultipartExpectedSizeHeaderInvalid {
                value: "bad<&".to_string(),
            },
            "/bucket/key",
            TEST_HOST_ID,
        );
        assert_eq!(resp.status_code, 400);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert_eq!(
            body,
            "<Error><Code>InvalidRequest</Code>\
             <Message>Value for x-amz-mp-object-size header is invalid: 'bad&lt;&amp;'</Message>\
             <RequestId>request-id</RequestId><HostId>host-id</HostId></Error>"
        );
    }

    #[test]
    fn invalid_redirect_location_error_response_uses_host_id_without_resource() {
        let err = ServerError::InvalidRedirectLocation {
            reason: "The website redirect location must have a prefix of 'http://' or 'https://' or '/'.".to_string(),
        };
        let resp = S3Response::error(&err, "/bucket/key", TEST_HOST_ID);
        assert_eq!(resp.status_code, 400);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("<Code>InvalidRedirectLocation</Code>"));
        assert!(body.contains("<HostId>"));
        assert!(!body.contains("<Resource>"));
    }

    #[test]
    fn metadata_too_large_detailed_error_response_includes_host_id() {
        let err = ServerError::MetadataTooLargeDetailed {
            size: 2049,
            max_size_allowed: 2048,
        };
        let resp = S3Response::error(&err, "/bucket/key", TEST_HOST_ID);
        assert_eq!(resp.status_code, 400);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("<Code>MetadataTooLarge</Code>"));
        assert!(body.contains("<Size>2049</Size>"));
        assert!(body.contains("<MaxSizeAllowed>2048</MaxSizeAllowed>"));
        assert!(body.contains("<HostId>"));
        assert!(!body.contains("<Resource>"));
    }

    #[test]
    fn invalid_range_error_response_includes_actual_object_size() {
        let err = ServerError::InvalidRange {
            range_requested: "bytes=100-200".to_string(),
            total_size: 26,
        };
        let resp = S3Response::error(&err, "/bucket/key", TEST_HOST_ID);
        assert_eq!(resp.status_code, 416);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("<Code>InvalidRange</Code>"));
        assert!(body.contains("<Message>The requested range is not satisfiable</Message>"));
        assert!(body.contains("<ActualObjectSize>26</ActualObjectSize>"));
        assert!(body.contains("<RequestId>request-id</RequestId>"));
        assert!(body.contains("<HostId>host-id</HostId>"));
        assert!(!body.contains("<Resource>"));
    }

    #[test]
    fn invalid_part_number_error_response_includes_part_counts() {
        let err = ServerError::InvalidPartNumber {
            part_number: 5,
            parts_count: 4,
        };
        let resp = S3Response::error(&err, "/bucket/key", TEST_HOST_ID);
        assert_eq!(resp.status_code, 416);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("<Code>InvalidPartNumber</Code>"));
        assert!(body.contains("<Message>The requested partnumber is not satisfiable</Message>"));
        assert!(body.contains("<PartNumberRequested>5</PartNumberRequested>"));
        assert!(body.contains("<ActualPartCount>4</ActualPartCount>"));
        assert!(body.contains("<RequestId>request-id</RequestId>"));
        assert!(body.contains("<HostId>host-id</HostId>"));
        assert!(!body.contains("<Resource>"));
    }

    #[test]
    fn error_response_uses_attached_request_id() {
        let _trace = observability::AttachedTrace::new(observability::TraceContext::from_ids(
            observability::TraceContextIds {
                trace_id: "0123456789abcdef0123456789abcdef".to_string(),
                request_id: "2VG1X5NNMZ52HKC0".to_string(),
            },
        ));
        let err = ServerError::Auth(auth::AuthError::MissingAuth);
        let resp = S3Response::error(&err, "/", TEST_HOST_ID);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("<RequestId>request-id</RequestId>"));
        assert!(body.contains("<HostId>host-id</HostId>"));
    }

    #[test]
    fn error_response_403() {
        let err = ServerError::Auth(auth::AuthError::MissingAuth);
        let resp = S3Response::error(&err, "/", TEST_HOST_ID);
        assert_eq!(resp.status_code, 403);
        assert_eq!(find_header(&resp, "Content-Type"), Some("application/xml"));
        assert_eq!(find_header(&resp, "Content-Length"), None);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("AccessDenied"));
    }

    #[test]
    fn presigned_expired_error_response_uses_access_denied_shape() {
        let err = ServerError::Auth(auth::AuthError::PresignedRequestExpired {
            x_amz_expires: 60,
            expires_epoch: 1_705_321_845,
            server_time_epoch: 1_705_321_900,
        });
        let wire_ids = WireResponseIds::new("2VG1X5NNMZ52HKC0", TEST_HOST_ID);
        let resp = S3Response::error_with_ids(&err, "/bucket/key", &wire_ids);
        assert_eq!(resp.status_code, 403);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("<Code>AccessDenied</Code>"));
        assert!(body.contains("<Message>Request has expired</Message>"));
        assert!(body.contains("<RequestId>2VG1X5NNMZ52HKC0</RequestId>"));
        assert!(body.contains("<HostId>host-id</HostId>"));
        assert!(!body.contains("<Resource>"));
    }

    #[test]
    fn invalid_sse_customer_key_md5_omits_resource() {
        let err = ServerError::InvalidSseCustomerKeyMd5;
        let wire_ids = WireResponseIds::new("2VG1X5NNMZ52HKC0", TEST_HOST_ID);
        let resp = S3Response::error_with_ids(&err, "/bucket/key", &wire_ids);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("<ArgumentName>x-amz-server-side-encryption</ArgumentName>"));
        assert!(!body.contains("<Resource>"));
        assert!(body.contains("<HostId>host-id</HostId>"));
    }

    #[test]
    fn sse_c_blocked_access_denied_uses_detailed_message() {
        let err = ServerError::SseCBlockedAccessDenied {
            requester_principal: "arn:aws:iam::111122223333:user/test".to_string(),
            action: "s3:PutObject".to_string(),
            resource: "arn:aws:s3:::bucket/key".to_string(),
        };
        let wire_ids = WireResponseIds::new("2VG1X5NNMZ52HKC0", TEST_HOST_ID);
        let resp = S3Response::error_with_ids(&err, "/bucket/key", &wire_ids);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("because this bucket has blocked upload requests"));
        assert!(body.contains("arn:aws:s3:::bucket/key"));
        assert!(body.contains("arn:aws:iam::111122223333:user/test"));
    }

    #[test]
    fn error_response_500() {
        let err = ServerError::Store(
            storage::test_support::store_failure_for_operation_failure_class(
                storage::StoreOperationFailureClass::Other,
            ),
        );
        let resp = S3Response::error(&err, "/x", TEST_HOST_ID);
        assert_eq!(resp.status_code, 500);
        assert_eq!(find_header(&resp, "Content-Type"), Some("application/xml"));
        assert_eq!(find_header(&resp, "Content-Length"), None);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("InternalError"));
        assert!(body.contains("We encountered an internal error. Please try again."));
        assert!(!body.contains("shard not found"));
    }

    #[test]
    fn error_response_internal_reason_is_sanitized() {
        let err = ServerError::InternalError {
            reason: "sqlite path /tmp/secret.db".to_string(),
        };
        let resp = S3Response::error(&err, "/x", TEST_HOST_ID);
        assert_eq!(resp.status_code, 500);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("InternalError"));
        assert!(body.contains("We encountered an internal error. Please try again."));
        assert!(!body.contains("/tmp/secret.db"));
    }

    #[test]
    fn error_response_identity_provider_failure_is_sanitized() {
        for err in [
            ServerError::Auth(auth::AuthError::IdentityProviderFailure(
                auth::IdentityProviderError::Unavailable,
            )),
            ServerError::IdentityProvider(auth::IdentityProviderError::Unavailable),
            ServerError::Auth(auth::AuthError::IdentityProviderFailure(
                auth::IdentityProviderError::InvalidRecord,
            )),
            ServerError::IdentityProvider(auth::IdentityProviderError::InvalidRecord),
        ] {
            let resp = S3Response::error(&err, "/x", TEST_HOST_ID);
            assert_eq!(resp.status_code, 500);
            let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
            assert!(body.contains("InternalError"));
            assert!(body.contains("We encountered an internal error. Please try again."));
            assert!(!body.contains("identity provider unavailable"));
            assert!(!body.contains("identity provider returned an invalid identity record"));
        }
    }

    #[test]
    fn error_response_metadata_blob_reason_is_sanitized() {
        let err = ServerError::MetadataBlobError {
            reason: "invalid metadata bytes: 0xFF".to_string(),
        };
        let resp = S3Response::error(&err, "/x", TEST_HOST_ID);
        assert_eq!(resp.status_code, 500);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("InternalError"));
        assert!(body.contains("We encountered an internal error. Please try again."));
        assert!(!body.contains("0xFF"));
    }

    #[test]
    fn error_response_internal_storage_and_implementation_errors_are_sanitized() {
        let internal_implementation_error =
            server_core::error::test_support::internal_implementation_error_redaction_fixture();
        let object_read_error = storage::test_support::object_read_failure_diagnostic_fixture();
        let bucket_listing_error =
            storage::test_support::bucket_listing_failure_diagnostic_fixture();
        let lifecycle_maintenance_error =
            storage::test_support::lifecycle_maintenance_failure_diagnostic_fixture();
        let lifecycle_mutation_error =
            storage::test_support::lifecycle_mutation_failure_diagnostic_fixture();
        let object_listing_error =
            storage::test_support::object_metadata_listing_failure_diagnostic_fixture();
        let object_mutation_error =
            storage::test_support::object_metadata_mutation_failure_diagnostic_fixture();
        let stream_upload_error = storage::test_support::stream_upload_failure_diagnostic_fixture();
        let direct_put_error = storage::test_support::direct_put_failure_diagnostic_fixture();
        let multipart_management_error =
            storage::test_support::multipart_management_failure_diagnostic_fixture();
        let multipart_completion_error =
            storage::test_support::multipart_completion_failure_diagnostic_fixture();
        let store_error = storage::test_support::store_failure_diagnostic_fixture();
        let cases: Vec<(ServerError, Vec<&str>)> = vec![
            (
                ServerError::BucketWriteDrain(
                    storage::test_support::bucket_write_drain_failure_for_kind(
                        storage::BucketWriteDrainFailureKind::InternalError,
                    ),
                ),
                vec!["bucket write drain failed"],
            ),
            (
                ServerError::BucketSnapshotLoad(
                    storage::test_support::bucket_snapshot_load_failure_for_kind(
                        storage::BucketSnapshotLoadFailureKind::InternalError,
                    ),
                ),
                vec!["bucket snapshot load failed"],
            ),
            (
                ServerError::ObjectRead(object_read_error.0),
                object_read_error.1.to_vec(),
            ),
            (
                ServerError::BucketListing(bucket_listing_error.0),
                bucket_listing_error.1.to_vec(),
            ),
            (
                ServerError::LifecycleMaintenance(lifecycle_maintenance_error.0),
                lifecycle_maintenance_error.1.to_vec(),
            ),
            (
                ServerError::LifecycleMutation(lifecycle_mutation_error.0),
                lifecycle_mutation_error.1.to_vec(),
            ),
            (
                ServerError::ObjectMetadataListing(object_listing_error.0),
                object_listing_error.1.to_vec(),
            ),
            (
                ServerError::ObjectMetadataMutation(object_mutation_error.0),
                object_mutation_error.1.to_vec(),
            ),
            (
                ServerError::StreamUpload(stream_upload_error.0),
                stream_upload_error.1.to_vec(),
            ),
            (
                ServerError::DirectPut(direct_put_error.0),
                direct_put_error.1.to_vec(),
            ),
            (
                ServerError::MultipartManagement(multipart_management_error.0),
                multipart_management_error.1.to_vec(),
            ),
            (
                ServerError::MultipartCompletion(multipart_completion_error.0),
                multipart_completion_error.1.to_vec(),
            ),
            (ServerError::Store(store_error.0), store_error.1.to_vec()),
            (
                internal_implementation_error.0,
                internal_implementation_error.1.to_vec(),
            ),
        ];

        for (err, leaks) in cases {
            let body = String::from_utf8(
                S3Response::error(&err, "/x", TEST_HOST_ID)
                    .into_test_body_bytes()
                    .unwrap(),
            )
            .unwrap();
            assert!(body.contains("InternalError"));
            assert!(body.contains("We encountered an internal error. Please try again."));
            for leak in leaks {
                assert!(!body.contains(leak), "unexpected leak {leak:?} in {body}");
            }
        }
    }

    #[test]
    fn presigned_streaming_hash_mismatch_has_aws_golden_xml_shape() {
        let mismatch = S3Response::error(
            &ServerError::PresignedStreamingContentSHA256Mismatch {
                client_hash: "STREAMING-AWS4-HMAC-SHA256-PAYLOAD".to_string(),
                server_hash: "computed".to_string(),
            },
            "/bucket/key",
            TEST_HOST_ID,
        );
        assert_eq!(mismatch.status_code, 400);
        assert_eq!(
            String::from_utf8(mismatch.into_test_body_bytes().unwrap()).unwrap(),
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <Error><Code>XAmzContentSHA256Mismatch</Code>\
             <Message>The provided 'x-amz-content-sha256' header does not match what was computed.</Message>\
             <ClientComputedContentSHA256>STREAMING-AWS4-HMAC-SHA256-PAYLOAD</ClientComputedContentSHA256>\
             <S3ComputedContentSHA256>computed</S3ComputedContentSHA256>\
             <RequestId>request-id</RequestId><HostId>host-id</HostId></Error>"
        );
    }

    #[test]
    fn slow_down_response_has_retry_after() {
        let resp = S3Response::error(&ServerError::SlowDown, "/", TEST_HOST_ID);
        assert_eq!(resp.status_code, 503);
        assert_eq!(find_header(&resp, "Retry-After"), Some("1"));
        assert_eq!(find_header(&resp, "Content-Length"), None);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("SlowDown"));
        assert!(body.contains("<Message>Please reduce your request rate.</Message>"));
    }

    #[test]
    fn error_response_has_xml_content_type() {
        let err = ServerError::MethodNotAllowed;
        let resp = S3Response::error(&err, "/", TEST_HOST_ID);
        assert_eq!(find_header(&resp, "Content-Type"), Some("application/xml"));
        assert_eq!(find_header(&resp, "Content-Length"), None);
        assert!(resp.stream.is_some());
    }

    // ── delete_objects ───────────────────────────────────────────────

    #[test]
    fn delete_objects_response() {
        use crate::coordinator::{DeleteObjectsResult, DeletedObject};
        let result = DeleteObjectsResult {
            deleted: vec![DeletedObject {
                key: "key1".into(),
                version_id: VersionId::Null,
                delete_marker: false,
            }],
            errors: vec![],
        };
        let resp = S3Response::delete_objects(&result, false);
        assert_eq!(resp.status_code, 200);
        assert_eq!(find_header(&resp, "Content-Type"), Some("application/xml"));
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("DeleteResult"));
        assert!(body.contains("key1"));
    }

    // ── list_object_versions ────────────────────────────────────────

    #[test]
    fn list_object_versions_response() {
        use crate::coordinator::{ListObjectVersionsResult, VersionEntry};
        let result = ListObjectVersionsResult {
            versions: vec![VersionEntry {
                key: "key1".into(),
                version_id: VersionId::Null,
                is_latest: true,
                size: 42,
                etag: "\"etag1\"".into(),
                last_modified: 0,
                is_delete_marker: false,
                checksum_algorithm: None,
                checksum_type: None,
            }],
            common_prefixes: vec![],
            is_truncated: false,
            next_key_marker: None,
            next_version_id_marker: None,
            owner_principal: "owner".into(),
            owner_canonical_id: CanonicalUserId::from_principal("owner"),
        };
        let resp =
            S3Response::list_object_versions("bucket", None, None, None, None, 1000, &result);
        assert_eq!(resp.status_code, 200);
        assert_eq!(find_header(&resp, "Content-Type"), Some("application/xml"));
        assert_eq!(find_header(&resp, "Content-Length"), None);
        assert!(resp.body.is_empty());
        assert!(resp.stream.is_some());
    }

    // ── parse_http_date ────────────────────────────────────────────

    #[test]
    fn parse_http_date_epoch() {
        assert_eq!(parse_http_date("Thu, 01 Jan 1970 00:00:00 GMT"), Some(0));
    }

    #[test]
    fn parse_http_date_known_date() {
        assert_eq!(
            parse_http_date("Mon, 15 Jan 2024 12:30:45 GMT"),
            Some(1705321845000)
        );
    }

    #[test]
    fn parse_http_date_round_trip() {
        let millis = 1705321845000u64;
        let formatted = format_http_date(millis);
        assert_eq!(parse_http_date(&formatted), Some(millis));
    }

    #[test]
    fn parse_http_date_round_trip_epoch() {
        let formatted = format_http_date(0);
        assert_eq!(parse_http_date(&formatted), Some(0));
    }

    #[test]
    fn parse_http_date_rejects_pre_epoch_date() {
        assert_eq!(parse_http_date("Wed, 31 Dec 1969 23:59:59 GMT"), None);
    }

    #[test]
    fn parse_http_date_invalid() {
        assert_eq!(parse_http_date("not a date"), None);
        assert_eq!(parse_http_date(""), None);
        assert_eq!(parse_http_date("����������������GMT"), None);
    }

    #[test]
    fn date_to_days_epoch() {
        assert_eq!(date_to_days(1970, 1, 1), 0);
    }

    #[test]
    fn date_to_days_round_trip() {
        for d in [0i64, 1, 365, 10957, 11016, 19782] {
            let (y, m, day) = days_to_date(d);
            assert_eq!(date_to_days(y, m, day), d, "failed round-trip for day {d}");
        }
    }

    // ── not_modified / precondition_failed ────────────────────────

    #[test]
    fn not_modified_response_has_etag_and_last_modified() {
        let resp = S3Response::not_modified("\"abcdef1234567890\"", 1705321845000);
        assert_eq!(resp.status_code, 304);
        assert_eq!(find_header(&resp, "ETag"), Some("\"abcdef1234567890\""));
        assert_eq!(
            find_header(&resp, "Last-Modified"),
            Some("Mon, 15 Jan 2024 12:30:45 GMT")
        );
        assert!(resp.body.is_empty());
    }
}
