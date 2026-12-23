// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

/// S3 operation routing from HTTP method + path + query.
use crate::error::ServerError;
use crate::http::request::{query_has_key, query_has_param, S3Request, ServiceRequest};
use storage::{BucketLookupName, BucketName, ObjectKey};

mod streaming;
pub use streaming::StreamingPut;
#[cfg(test)]
pub(super) use streaming::StreamingWriteOp;
pub(super) use streaming::{
    is_streaming_write, route_streaming, StreamingEntryFailure, StreamingRoute,
};

pub(super) enum BufferedRoute<'a> {
    Object(ObjectMethod<'a>),
    Legacy(LegacyRoute<'a>),
}

#[derive(Debug)]
pub(super) enum BufferedRouteError {
    S3(S3RouteFailure),
    S3Control(S3ControlRouteError),
}

/// The router binds ordinary PUT and GET to their originating request.
pub struct BufferedObject<'a> {
    request: &'a ServiceRequest,
    bucket: BucketName,
    key: String,
}

impl<'a> BufferedObject<'a> {
    pub(super) fn parts(&self) -> (&'a ServiceRequest, &BucketName, &str) {
        (self.request, &self.bucket, &self.key)
    }
}

/// Only routing can bind a legacy operation to a request. An operation
/// assembled by a handler cannot authorize legacy error rendering.
pub struct LegacyRoute<'a> {
    request: &'a ServiceRequest,
    operation: ServiceOperation<LegacyOperation<'a>>,
}

impl<'a> LegacyRoute<'a> {
    pub(super) fn parts(&self) -> (&'a ServiceRequest, &ServiceOperation<LegacyOperation<'a>>) {
        (self.request, &self.operation)
    }

    pub(super) fn into_parts(self) -> (&'a ServiceRequest, ServiceOperation<LegacyOperation<'a>>) {
        (self.request, self.operation)
    }
}

/// Only an ordinary PUT can enter write validation. Copy-source requests
/// and GETs never receive this binding.
///
/// ```compile_fail,E0423
/// use server_http::http::router::{BufferedObject, BufferedPut};
/// fn substitute(get: BufferedObject<'_>) {
///     let _ = BufferedPut(get);
/// }
/// ```
pub struct BufferedPut<'a>(BufferedObject<'a>);

impl<'a> BufferedPut<'a> {
    pub(super) fn parts(&self) -> (&'a ServiceRequest, &BucketName, &str) {
        self.0.parts()
    }
}

pub(super) enum ObjectMethod<'a> {
    Put(BufferedPut<'a>),
    Get(BufferedObject<'a>),
}

impl<'a> ObjectMethod<'a> {
    pub(super) fn parts(&self) -> (&'a ServiceRequest, &BucketName, &str) {
        match self {
            Self::Put(put) => put.parts(),
            Self::Get(get) => get.parts(),
        }
    }
}

/// Header presence selects the copy path before parsing its value. Keep the
/// source out of operation debug output, which is used in request tracing.
pub(super) struct CopySourceHeader<'a>(&'a str);

impl<'a> CopySourceHeader<'a> {
    const NAME: &'static str = "x-amz-copy-source";

    pub(super) fn present_in(headers: &http::HeaderMap) -> bool {
        headers.contains_key(Self::NAME)
    }

    pub(super) fn find(request: &'a S3Request) -> Option<Self> {
        request.header(Self::NAME).map(Self)
    }

    pub(super) fn value(self) -> &'a str {
        self.0
    }
}

impl std::fmt::Debug for CopySourceHeader<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CopySourceHeader")
    }
}

// Keep one declaration of the shared routes. Moving an operation out of these
// groups removes its variant from the legacy dispatcher at compile time.
macro_rules! s3_routes {
    (bucket: [$($bucket:ident,)*], object: [$($object:ident,)*]) => {
        /// Recognized S3 operations before header discrimination.
        #[derive(Debug, PartialEq, Eq)]
        pub enum S3Operation {
            ListBuckets,
            PutObject { bucket: BucketName, key: String },
            GetObject { bucket: BucketName, key: String },
            $( $bucket { bucket: BucketName }, )*
            $( $object { bucket: BucketName, key: String }, )*
            OptionsRequest { bucket: BucketName, key: Option<String> },
        }

        #[derive(Debug)]
        pub(super) enum LegacyOperation<'a> {
            ListBuckets,
            CopyObject { bucket: BucketName, key: String, source: CopySourceHeader<'a> },
            $( $bucket { bucket: BucketName }, )*
            $( $object { bucket: BucketName, key: String }, )*
            OptionsRequest { bucket: BucketName, key: Option<String> },
        }

        impl S3Operation {
            route_accessors!([$($bucket,)*], [PutObject, GetObject, $($object,)*]);

            fn into_buffered(self, request: &ServiceRequest) -> BufferedRoute<'_> {
                use LegacyOperation as Legacy;
                let object = |bucket, key| BufferedObject { request, bucket, key };
                let operation = match self {
                    Self::PutObject { bucket, key } => match CopySourceHeader::find(request.request()) {
                        Some(source) => Legacy::CopyObject { bucket, key, source },
                        None => return BufferedRoute::Object(ObjectMethod::Put(BufferedPut(object(bucket, key)))),
                    },
                    Self::GetObject { bucket, key } => return BufferedRoute::Object(ObjectMethod::Get(object(bucket, key))),
                    Self::ListBuckets => Legacy::ListBuckets,
                    $( Self::$bucket { bucket } => Legacy::$bucket { bucket }, )*
                    $( Self::$object { bucket, key } => Legacy::$object { bucket, key }, )*
                    Self::OptionsRequest { bucket, key } => Legacy::OptionsRequest { bucket, key },
                };
                BufferedRoute::Legacy(LegacyRoute { request, operation: ServiceOperation::S3(operation) })
            }
        }

        impl LegacyOperation<'_> {
            route_accessors!([$($bucket,)*], [CopyObject, $($object,)*]);
        }
    };
}

macro_rules! route_accessors {
    ([$($bucket:ident,)*], [$($object:ident,)*]) => {
        #[must_use]
        pub fn object_key(&self) -> Option<&str> {
            match self {
                $(Self::$object { key, .. } => Some(key),)*
                Self::OptionsRequest { key, .. } => key.as_deref(),
                Self::ListBuckets $(| Self::$bucket { .. })* => None,
            }
        }

        #[must_use]
        pub fn bucket_name(&self) -> Option<&BucketName> {
            match self {
                Self::ListBuckets => None,
                $(Self::$bucket { bucket } => Some(bucket),)*
                $(Self::$object { bucket, .. } => Some(bucket),)*
                Self::OptionsRequest { bucket, .. } => Some(bucket),
            }
        }
    };
}

s3_routes! {
    bucket: [
        CreateBucket,
        DeleteBucket,
        HeadBucket,
        GetBucketLocation,
        ListObjectsV1,
        ListObjectsV2,
        PostObject,
        DeleteObjects,
        ListObjectVersions,
        PutBucketVersioning,
        GetBucketVersioning,
        PutBucketObjectLockConfiguration,
        GetBucketObjectLockConfiguration,
        PutBucketEncryption,
        GetBucketEncryption,
        DeleteBucketEncryption,
        PutBucketCors,
        GetBucketCors,
        DeleteBucketCors,
        PutBucketTagging,
        GetBucketTagging,
        DeleteBucketTagging,
        PutBucketAbac,
        GetBucketAbac,
        PutBucketLifecycle,
        GetBucketLifecycle,
        DeleteBucketLifecycle,
        PutBucketPublicAccessBlock,
        GetBucketPublicAccessBlock,
        DeleteBucketPublicAccessBlock,
        GetBucketAcl,
        PutBucketAcl,
        PutBucketOwnershipControls,
        GetBucketOwnershipControls,
        DeleteBucketOwnershipControls,
        ListMultipartUploads,
        PutBucketPolicy,
        GetBucketPolicy,
        GetBucketPolicyStatus,
        DeleteBucketPolicy,
    ],
    object: [
        DeleteObject,
        HeadObject,
        PutObjectTagging,
        GetObjectTagging,
        DeleteObjectTagging,
        PutObjectRetention,
        GetObjectRetention,
        PutObjectLegalHold,
        GetObjectLegalHold,
        PutObjectAcl,
        GetObjectAcl,
        GetObjectAttributes,
        CreateMultipartUpload,
        UploadPart,
        CompleteMultipartUpload,
        AbortMultipartUpload,
        ListParts,
    ]
}

/// Trusted local endpoint configuration. This value is selected by the
/// listener entry point, never from `Host`, SNI, or another request field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EndpointKind {
    /// Ordinary S3 only. This is the only endpoint kind available over HTTP.
    S3Only,
    /// One TLS listener serving S3 and the initial S3 Control surface.
    SharedRegional,
    /// Regional STS Query API endpoint. It is selected by listener
    /// configuration and cannot be reached by changing request authority.
    StsOnly,
}

/// Service selected from the trusted endpoint and request target.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ServiceKind {
    S3,
    S3Control,
}

impl ServiceKind {
    #[must_use]
    pub const fn signing_service(self) -> auth::SigningService {
        match self {
            Self::S3 => auth::SigningService::S3,
            Self::S3Control => auth::SigningService::S3Control,
        }
    }

    #[must_use]
    pub fn canonical_signing_path(self, path: &str) -> String {
        match self {
            Self::S3 => path.to_string(),
            Self::S3Control => path
                .replacen("/v20180820/tags%2F", "/v20180820/tags/", 1)
                .replacen("/v20180820/tags%2f", "/v20180820/tags/", 1),
        }
    }
}

/// Recognized S3 Control operations on the versioned tag-resource path.
#[derive(Debug, PartialEq, Eq)]
pub enum S3ControlOperation {
    ListTagsForResource { bucket: BucketName },
    TagResource { bucket: BucketName },
    UntagResource { bucket: BucketName },
    HeadBucketTags,
    MethodNotAllowed { method: String },
    Options,
}

/// S3 Control routing failures selected before service authentication.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum S3ControlRouteError {
    InvalidUri { uri: String },
    EmptyBadRequest,
    FrontendBadRequest,
}

/// Routing failures retain the endpoint service family needed for rendering.
#[derive(Debug)]
pub(in crate::http) enum ServiceRouteError {
    S3(S3RouteRejection),
    S3Control(S3ControlRouteError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::http) enum S3RouteIdentity {
    InvalidBucket,
    MissingBucket,
    InvalidUri,
    KeyTooLong,
    BucketObservationFailed,
    InvalidKey,
    NullTarget,
    BadMethod,
    MethodNotAllowed,
    ObjectMethodNotAllowed,
    MultipartMethodNotAllowed,
}

#[derive(Debug)]
enum S3RouteError {
    InvalidBucket { name: String, reason: String },
    MissingBucket(String),
    InvalidUri,
    KeyTooLong { size: usize, bucket: BucketName },
    ObservedKeyTooLong(usize),
    BucketObservationFailed(ServerError),
    InvalidKey(String),
    NullTarget,
    BadMethod,
    MethodNotAllowed,
    ObjectMethodNotAllowed,
    MultipartMethodNotAllowed,
}

/// Only S3 routing constructs this rejection. The mapper consumes its fixed
/// identity together with the original cause.
///
/// ```compile_fail,E0603
/// use server_http::http::router::S3RouteRejection;
/// let _forged: Option<S3RouteRejection> = None;
/// ```
#[derive(Debug)]
pub(in crate::http) struct S3RouteRejection(S3RouteError);

/// Routing owns the cause and the request identity used to render it.
/// Private construction prevents another request's context from being supplied
/// at the response boundary.
///
/// ```compile_fail,E0603
/// use server_http::http::router::S3RouteFailure;
/// fn substitute(_first: S3RouteFailure, _second: S3RouteFailure) {}
/// ```
pub(in crate::http) struct S3RouteFailure {
    rejection: S3RouteRejection,
    context: crate::http::ResponseTraceMeta,
    admission: Option<crate::http::HttpRequestAdmission>,
    origin: Option<Box<crate::http::request::CorsOrigin>>,
}

/// The only routing failure accepted by the wire mapper. Its constructor is
/// private to the router; oversized-key failures enter this state only after
/// the bucket observation has selected the final error.
///
/// ```compile_fail,E0603
/// use server_http::http::router::ResolvedS3RouteFailure;
/// let _forged: Option<ResolvedS3RouteFailure> = None;
/// ```
pub(in crate::http) struct ResolvedS3RouteFailure(S3RouteFailure);

impl std::fmt::Debug for S3RouteFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3RouteFailure")
            .field("rejection", &self.rejection)
            .finish_non_exhaustive()
    }
}

impl S3RouteFailure {
    fn buffered(request: &ServiceRequest, rejection: S3RouteRejection) -> Self {
        Self {
            rejection,
            context: request.context().clone(),
            admission: request.request().http_admission.clone(),
            origin: request.request().cors_origin().map(Box::new),
        }
    }

    fn streaming(
        intake: &crate::http::request::RequestIntake,
        admission: &crate::http::HttpRequestAdmission,
        rejection: S3RouteRejection,
    ) -> Self {
        Self {
            rejection,
            context: intake.context().clone(),
            admission: Some(admission.clone()),
            origin: crate::http::request::CorsOrigin::from_headers(&intake.parts().headers)
                .map(Box::new),
        }
    }

    pub(in crate::http) fn into_ready(self) -> Result<ResolvedS3RouteFailure, Self> {
        if matches!(&self.rejection.0, S3RouteError::KeyTooLong { .. }) {
            Err(self)
        } else {
            Ok(ResolvedS3RouteFailure(self))
        }
    }

    fn origin(&self) -> Option<&crate::http::request::CorsOrigin> {
        self.origin.as_deref()
    }

    fn context_method(&self) -> &str {
        &self.context.method
    }

    fn invalid_bucket_name(&self) -> Option<&str> {
        match &self.rejection.0 {
            S3RouteError::InvalidBucket { name, .. } => Some(name),
            _ => None,
        }
    }

    /// Resolve key-length precedence through one bucket handle. The same
    /// observation supplies CORS, so a bucket recreation cannot change the
    /// selected error's provenance during response construction.
    fn observe_bucket(
        self,
        coordinator: &crate::coordinator::Coordinator,
    ) -> (
        ResolvedS3RouteFailure,
        Option<crate::coordinator::BucketCorsSource>,
    ) {
        let mut pending = match self.into_ready() {
            Ok(ready) => return (ready, None),
            Err(pending) => pending,
        };
        let S3RouteError::KeyTooLong { ref bucket, .. } = pending.rejection.0 else {
            unreachable!("only an oversized key remains pending")
        };
        let bucket = bucket.clone();
        let observation = coordinator.admit_storage_route_for_request().map_or_else(
            |error| crate::coordinator::BucketCorsResult::before_acquisition(Err(error)),
            |admission| {
                coordinator.bucket_region_presence_with_cors_on_admitted_route(&admission, &bucket)
            },
        );
        let (result, source) = observation.into_parts();
        pending.rejection.0 = match result {
            Ok(true) => match pending.rejection.0 {
                S3RouteError::KeyTooLong { size, .. } => S3RouteError::ObservedKeyTooLong(size),
                _ => unreachable!("only an oversized key remains pending"),
            },
            Ok(false) => S3RouteError::MissingBucket(bucket.as_str().to_string()),
            Err(error) => S3RouteError::BucketObservationFailed(error),
        };
        (ResolvedS3RouteFailure(pending), Some(source))
    }

    #[cfg(test)]
    pub(in crate::http) fn into_error(self) -> ServerError {
        self.rejection.into_error()
    }
}

impl ResolvedS3RouteFailure {
    fn origin(&self) -> Option<&crate::http::request::CorsOrigin> {
        self.0.origin()
    }

    fn context_method(&self) -> &str {
        self.0.context_method()
    }

    pub(in crate::http) fn invalid_bucket_name(&self) -> Option<&str> {
        self.0.invalid_bucket_name()
    }

    pub(in crate::http) fn into_parts(
        self,
    ) -> (
        S3RouteRejection,
        crate::http::ResponseTraceMeta,
        Option<crate::http::HttpRequestAdmission>,
    ) {
        (self.0.rejection, self.0.context, self.0.admission)
    }
}

impl crate::http::HttpFrontend {
    pub(in crate::http) fn routing_rejected(
        &self,
        failure: S3RouteFailure,
    ) -> crate::http::DispatchedResponse {
        let (failure, source) = failure.observe_bucket(&self.coordinator);
        let origin = failure.origin().cloned();
        let method = failure.context_method().to_string();
        let mut response = crate::http::contracts::routing_rejected(failure);
        if let (Some(origin), Some(source)) = (origin, source) {
            if let crate::coordinator::BucketCorsSelection::FromBucketSnapshot(xml) =
                source.selection()
            {
                response.add_cors(self.actual_cors_headers_from_config(xml, &origin, &method));
            }
        }
        response
    }
}

impl S3RouteRejection {
    pub(in crate::http) fn reject_before_body_collection(&self) -> bool {
        matches!(
            &self.0,
            S3RouteError::InvalidBucket { .. }
                | S3RouteError::MissingBucket(_)
                | S3RouteError::InvalidUri
                | S3RouteError::KeyTooLong { .. }
                | S3RouteError::InvalidKey(_)
                | S3RouteError::NullTarget
                | S3RouteError::MultipartMethodNotAllowed
        )
    }

    pub(in crate::http) fn into_parts(self) -> (S3RouteIdentity, ServerError) {
        use S3RouteError as E;
        match self.0 {
            E::InvalidBucket { reason, .. } => (
                S3RouteIdentity::InvalidBucket,
                ServerError::InvalidBucketName { reason },
            ),
            E::MissingBucket(name) => (
                S3RouteIdentity::MissingBucket,
                ServerError::BucketNotFound { name },
            ),
            E::InvalidUri => (
                S3RouteIdentity::InvalidUri,
                ServerError::InvalidURI {
                    reason: "Couldn't parse the specified URI.".to_string(),
                },
            ),
            E::KeyTooLong { size, .. } | E::ObservedKeyTooLong(size) => (
                S3RouteIdentity::KeyTooLong,
                ServerError::KeyTooLongError {
                    size,
                    max_size_allowed: 1024,
                },
            ),
            E::BucketObservationFailed(error) => (S3RouteIdentity::BucketObservationFailed, error),
            E::InvalidKey(reason) => (
                S3RouteIdentity::InvalidKey,
                ServerError::InvalidRequest { reason },
            ),
            E::NullTarget => (
                S3RouteIdentity::NullTarget,
                ServerError::InvalidRequest {
                    reason: "request target contains a null byte".to_string(),
                },
            ),
            E::BadMethod => (
                S3RouteIdentity::BadMethod,
                ServerError::BadRequest {
                    reason: "An error occurred when parsing the HTTP request.".to_string(),
                },
            ),
            E::MethodNotAllowed => (
                S3RouteIdentity::MethodNotAllowed,
                ServerError::MethodNotAllowed,
            ),
            E::ObjectMethodNotAllowed => (
                S3RouteIdentity::ObjectMethodNotAllowed,
                ServerError::MethodNotAllowed,
            ),
            E::MultipartMethodNotAllowed => (
                S3RouteIdentity::MultipartMethodNotAllowed,
                ServerError::PutMultipartUploadMethodNotAllowed,
            ),
        }
    }

    pub(in crate::http) fn into_error(self) -> ServerError {
        self.into_parts().1
    }
}

/// Service-level operation selected before authentication.
#[derive(Debug, PartialEq, Eq)]
pub enum ServiceOperation<S3 = S3Operation> {
    S3(S3),
    S3Control(S3ControlOperation),
}

impl<S3> ServiceOperation<S3> {
    #[must_use]
    pub(crate) const fn service_kind(&self) -> ServiceKind {
        match self {
            Self::S3(_) => ServiceKind::S3,
            Self::S3Control(_) => ServiceKind::S3Control,
        }
    }

    #[must_use]
    pub const fn s3(&self) -> Option<&S3> {
        match self {
            Self::S3(operation) => Some(operation),
            Self::S3Control(_) => None,
        }
    }
}

fn s3_control_resource_path(path: &str) -> Option<&str> {
    let trimmed = path.strip_prefix('/').unwrap_or(path);
    trimmed
        .strip_prefix("v20180820/tags/")
        .or_else(|| trimmed.strip_prefix("v20180820/tags%2F"))
        .or_else(|| trimmed.strip_prefix("v20180820/tags%2f"))
}

fn has_malformed_percent_triplet(value: &str) -> bool {
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] != b'%' {
            index += 1;
            continue;
        }
        if index + 2 >= bytes.len()
            || !bytes[index + 1].is_ascii_hexdigit()
            || !bytes[index + 2].is_ascii_hexdigit()
        {
            return true;
        }
        index += 3;
    }
    false
}

fn is_s3_control_candidate_path(path: &str) -> bool {
    let path = path.strip_prefix('/').unwrap_or(path);
    let path = path.strip_prefix('/').unwrap_or(path);
    let mut components = path.split('/');
    let Some(version) = components.next() else {
        return false;
    };
    let Some(resource_family) = components.next() else {
        return version == "v20180820" && path.ends_with("/tags");
    };
    let version_shape = version.len() == 9
        && matches!(version.as_bytes().first(), Some(b'v' | b'V'))
        && version.as_bytes()[1..].iter().all(u8::is_ascii_digit);
    version_shape && resource_family.starts_with("tag")
}

fn invalid_s3_control_uri(path: &str, decoded_resource: Option<&str>) -> String {
    if let Some(decoded_resource) = decoded_resource {
        if path.starts_with("/v20180820/tags/")
            || path.starts_with("/v20180820/tags%2F")
            || path.starts_with("/v20180820/tags%2f")
        {
            return format!("tags/{decoded_resource}");
        }
    }
    path.to_string()
}

fn parse_s3_control_bucket_resource(
    path: &str,
    resource_path: &str,
) -> Result<BucketName, S3ControlRouteError> {
    if has_malformed_percent_triplet(path) {
        return Err(S3ControlRouteError::EmptyBadRequest);
    }
    let resource_arn =
        crate::http::request::percent_decode_strict(resource_path).map_err(|_| {
            S3ControlRouteError::InvalidUri {
                uri: path.to_string(),
            }
        })?;
    let bucket = resource_arn
        .strip_prefix("arn:aws:s3:::")
        .filter(|bucket| !bucket.is_empty() && !bucket.contains('/'))
        .and_then(|bucket| BucketName::try_from(bucket.to_string()).ok())
        .ok_or_else(|| S3ControlRouteError::InvalidUri {
            uri: invalid_s3_control_uri(path, Some(&resource_arn)),
        })?;
    Ok(bucket)
}

fn route_s3_control(method: &str, path: &str) -> Result<S3ControlOperation, S3ControlRouteError> {
    if has_malformed_percent_triplet(path) {
        return Err(S3ControlRouteError::EmptyBadRequest);
    }
    if matches!(method, "PROPFIND" | "X-ARGMIN-PROBE") {
        return Err(S3ControlRouteError::FrontendBadRequest);
    }
    let Some(resource_path) = s3_control_resource_path(path) else {
        let decoded = crate::http::request::percent_decode_strict(path).map_err(|_| {
            S3ControlRouteError::InvalidUri {
                uri: path.to_string(),
            }
        })?;
        let uri = if let Some(relative) = decoded.strip_prefix("/v20180820/") {
            relative.to_string()
        } else {
            path.to_string()
        };
        return Err(S3ControlRouteError::InvalidUri { uri });
    };
    let bucket = parse_s3_control_bucket_resource(path, resource_path)?;
    match method {
        "GET" => Ok(S3ControlOperation::ListTagsForResource { bucket }),
        "POST" => Ok(S3ControlOperation::TagResource { bucket }),
        "DELETE" => Ok(S3ControlOperation::UntagResource { bucket }),
        "HEAD" => Ok(S3ControlOperation::HeadBucketTags),
        "OPTIONS" => Ok(S3ControlOperation::Options),
        "PUT" | "PATCH" => Ok(S3ControlOperation::MethodNotAllowed {
            method: method.to_string(),
        }),
        _ => Ok(S3ControlOperation::MethodNotAllowed {
            method: method.to_string(),
        }),
    }
}

pub(super) fn route_buffered(
    request: &ServiceRequest,
) -> Result<BufferedRoute<'_>, BufferedRouteError> {
    let req = request.request();
    let operation = route_service(
        request.endpoint(),
        req.method.as_str(),
        req.path(),
        req.query_string(),
    )
    .map_err(|error| match error {
        ServiceRouteError::S3(rejection) => {
            BufferedRouteError::S3(S3RouteFailure::buffered(request, rejection))
        }
        ServiceRouteError::S3Control(rejection) => BufferedRouteError::S3Control(rejection),
    })?;
    Ok(match operation {
        ServiceOperation::S3(s3) => s3.into_buffered(request),
        ServiceOperation::S3Control(control) => BufferedRoute::Legacy(LegacyRoute {
            request,
            operation: ServiceOperation::S3Control(control),
        }),
    })
}

/// Route a request using only trusted listener configuration and its request
/// target. Request authority text is deliberately absent from this API.
pub(in crate::http) fn route_service(
    endpoint: EndpointKind,
    method: &str,
    path: &str,
    query: &str,
) -> Result<ServiceOperation, ServiceRouteError> {
    match endpoint {
        EndpointKind::SharedRegional if is_s3_control_candidate_path(path) => {
            route_s3_control(method, path)
                .map(ServiceOperation::S3Control)
                .map_err(ServiceRouteError::S3Control)
        }
        EndpointKind::S3Only | EndpointKind::SharedRegional => route_typed(method, path, query)
            .map(ServiceOperation::S3)
            .map_err(ServiceRouteError::S3),
        EndpointKind::StsOnly => {
            unreachable!("the S3-family router cannot route an STS-only endpoint")
        }
    }
}

/// Validate an S3 bucket name per AWS rules.
///
/// Rules enforced:
/// - 3-63 characters long
/// - Only lowercase letters, digits, hyphens, and periods
/// - Must start and end with a letter or digit
/// - No consecutive periods (`..`)
/// - No dot-dash (`.-`) or dash-dot (`-.`)
/// - Not formatted as an IP address
/// - Must not start with `xn--` (reserved for IDN/Punycode)
fn parse_bucket_name(name: &str) -> Result<BucketName, S3RouteRejection> {
    BucketName::try_from(name).map_err(|error| {
        S3RouteRejection(S3RouteError::InvalidBucket {
            name: name.to_string(),
            reason: error.to_string(),
        })
    })
}

/// Validate an S3 object key.
/// 1-1024 bytes, no null bytes.
fn validate_object_key(key: &str, bucket: &BucketName) -> Result<(), S3RouteRejection> {
    ObjectKey::try_from(key).map(|_| ()).map_err(|error| {
        if let storage::ObjectKeyError::InvalidLength { length } = error {
            if length > 1024 {
                return S3RouteRejection(S3RouteError::KeyTooLong {
                    size: length,
                    bucket: bucket.clone(),
                });
            }
        }
        match error {
            storage::ObjectKeyError::ContainsNullByte => S3RouteRejection(S3RouteError::NullTarget),
            _ => S3RouteRejection(S3RouteError::InvalidKey(error.to_string())),
        }
    })
}

/// Route an HTTP request to an S3 operation.
///
/// Path-style addressing only: `/<bucket>` or `/<bucket>/<key...>`.
pub fn route(method: &str, path: &str, query: &str) -> Result<S3Operation, ServerError> {
    route_typed(method, path, query).map_err(S3RouteRejection::into_error)
}

fn route_typed(method: &str, path: &str, query: &str) -> Result<S3Operation, S3RouteRejection> {
    if !matches!(
        method,
        "GET" | "PUT" | "POST" | "DELETE" | "HEAD" | "OPTIONS" | "PATCH"
    ) {
        return Err(S3RouteRejection(S3RouteError::BadMethod));
    }
    // S3 treats exactly two leading slashes as one path separator. Three
    // retain an empty bucket component. The object key's own slashes remain
    // untouched, including `/bucket//key`.
    let trimmed = path
        .strip_prefix("//")
        .filter(|rest| !rest.starts_with('/'))
        .or_else(|| path.strip_prefix('/'))
        .unwrap_or(path);

    if trimmed.is_empty() {
        // Root path: GET / = ListBuckets
        return match method {
            "GET" => Ok(S3Operation::ListBuckets),
            _ => Err(S3RouteRejection(S3RouteError::MethodNotAllowed)),
        };
    }

    // Split into bucket and optional key (percent-decode key later)
    let (bucket, key) = match trimmed.find('/') {
        Some(pos) => {
            let bucket = &trimmed[..pos];
            let key = &trimmed[pos + 1..];
            (bucket, if key.is_empty() { None } else { Some(key) })
        }
        None => (trimmed, None),
    };

    let bucket_bytes = crate::http::request::percent_decode_bytes(bucket);
    let key_bytes = key.map(crate::http::request::percent_decode_bytes);
    if bucket_bytes.contains(&0) || key_bytes.as_ref().is_some_and(|bytes| bytes.contains(&0)) {
        return Err(S3RouteRejection(S3RouteError::NullTarget));
    }
    // S3 validates the object-key UTF-8 before the bucket name. A decoded NUL
    // anywhere in the target takes precedence over both checks.
    let decoded_key = key_bytes
        .map(String::from_utf8)
        .transpose()
        .map_err(|_| S3RouteRejection(S3RouteError::InvalidUri))?;
    let bucket =
        String::from_utf8(bucket_bytes).map_err(|_| S3RouteRejection(S3RouteError::InvalidUri))?;
    let bucket = if is_create_bucket_target(method, key, query) {
        parse_bucket_name(&bucket)?
    } else {
        match BucketName::classify_lookup(&bucket) {
            BucketLookupName::Current(bucket) => bucket,
            BucketLookupName::Historical => {
                return Err(S3RouteRejection(S3RouteError::MissingBucket(bucket)));
            }
            BucketLookupName::Invalid(error) => {
                return Err(S3RouteRejection(S3RouteError::InvalidBucket {
                    name: bucket,
                    reason: error.to_string(),
                }));
            }
        }
    };
    if let Some(ref k) = decoded_key {
        validate_object_key(k, &bucket)?;
    }

    match (method, decoded_key) {
        // OPTIONS requests (preflight CORS)
        ("OPTIONS", key) => Ok(S3Operation::OptionsRequest {
            bucket: bucket.clone(),
            key,
        }),

        // Bucket-level operations (no key)
        ("PUT", None) if query_has_key(query, "versioning") => {
            Ok(S3Operation::PutBucketVersioning {
                bucket: bucket.clone(),
            })
        }
        ("PUT", None) if query_has_key(query, "object-lock") => {
            Ok(S3Operation::PutBucketObjectLockConfiguration {
                bucket: bucket.clone(),
            })
        }
        ("PUT", None) if query_has_key(query, "encryption") => {
            Ok(S3Operation::PutBucketEncryption {
                bucket: bucket.clone(),
            })
        }
        ("PUT", None) if query_has_key(query, "cors") => Ok(S3Operation::PutBucketCors {
            bucket: bucket.clone(),
        }),
        ("PUT", None) if query_has_key(query, "tagging") => Ok(S3Operation::PutBucketTagging {
            bucket: bucket.clone(),
        }),
        ("PUT", None) if query_has_key(query, "abac") => Ok(S3Operation::PutBucketAbac {
            bucket: bucket.clone(),
        }),
        ("PUT", None) if query_has_key(query, "lifecycle") => Ok(S3Operation::PutBucketLifecycle {
            bucket: bucket.clone(),
        }),
        ("PUT", None) if query_has_key(query, "publicAccessBlock") => {
            Ok(S3Operation::PutBucketPublicAccessBlock {
                bucket: bucket.clone(),
            })
        }
        ("PUT", None) if query_has_key(query, "acl") => Ok(S3Operation::PutBucketAcl {
            bucket: bucket.clone(),
        }),
        ("PUT", None) if query_has_key(query, "ownershipControls") => {
            Ok(S3Operation::PutBucketOwnershipControls {
                bucket: bucket.clone(),
            })
        }
        ("PUT", None) if query_has_key(query, "policy") => Ok(S3Operation::PutBucketPolicy {
            bucket: bucket.clone(),
        }),
        ("PUT", None) => Ok(S3Operation::CreateBucket {
            bucket: bucket.clone(),
        }),
        ("DELETE", None) if query_has_key(query, "cors") => Ok(S3Operation::DeleteBucketCors {
            bucket: bucket.clone(),
        }),
        ("DELETE", None) if query_has_key(query, "encryption") => {
            Ok(S3Operation::DeleteBucketEncryption {
                bucket: bucket.clone(),
            })
        }
        ("DELETE", None) if query_has_key(query, "publicAccessBlock") => {
            Ok(S3Operation::DeleteBucketPublicAccessBlock {
                bucket: bucket.clone(),
            })
        }
        ("DELETE", None) if query_has_key(query, "ownershipControls") => {
            Ok(S3Operation::DeleteBucketOwnershipControls {
                bucket: bucket.clone(),
            })
        }
        ("DELETE", None) if query_has_key(query, "tagging") => {
            Ok(S3Operation::DeleteBucketTagging {
                bucket: bucket.clone(),
            })
        }
        ("DELETE", None) if query_has_key(query, "lifecycle") => {
            Ok(S3Operation::DeleteBucketLifecycle {
                bucket: bucket.clone(),
            })
        }
        ("DELETE", None) if query_has_key(query, "policy") => Ok(S3Operation::DeleteBucketPolicy {
            bucket: bucket.clone(),
        }),
        ("DELETE", None) => Ok(S3Operation::DeleteBucket {
            bucket: bucket.clone(),
        }),
        ("HEAD", None) => Ok(S3Operation::HeadBucket {
            bucket: bucket.clone(),
        }),
        ("GET", None) => {
            if query_has_key(query, "location") {
                return Ok(S3Operation::GetBucketLocation {
                    bucket: bucket.clone(),
                });
            }
            // Check for ?uploads → ListMultipartUploads
            if query_has_key(query, "uploads") {
                return Ok(S3Operation::ListMultipartUploads {
                    bucket: bucket.clone(),
                });
            }
            // Check for ?ownershipControls → GetBucketOwnershipControls
            if query_has_key(query, "ownershipControls") {
                return Ok(S3Operation::GetBucketOwnershipControls {
                    bucket: bucket.clone(),
                });
            }
            // Check for ?publicAccessBlock → GetBucketPublicAccessBlock
            if query_has_key(query, "publicAccessBlock") {
                return Ok(S3Operation::GetBucketPublicAccessBlock {
                    bucket: bucket.clone(),
                });
            }
            // Check for ?cors → GetBucketCors
            if query_has_key(query, "cors") {
                return Ok(S3Operation::GetBucketCors {
                    bucket: bucket.clone(),
                });
            }
            // Check for ?tagging → GetBucketTagging
            if query_has_key(query, "tagging") {
                return Ok(S3Operation::GetBucketTagging {
                    bucket: bucket.clone(),
                });
            }
            if query_has_key(query, "abac") {
                return Ok(S3Operation::GetBucketAbac {
                    bucket: bucket.clone(),
                });
            }
            if query_has_key(query, "lifecycle") {
                return Ok(S3Operation::GetBucketLifecycle {
                    bucket: bucket.clone(),
                });
            }
            // Check for ?policy → GetBucketPolicy
            if query_has_key(query, "policy") {
                return Ok(S3Operation::GetBucketPolicy {
                    bucket: bucket.clone(),
                });
            }
            // Check for ?policyStatus → GetBucketPolicyStatus
            if query_has_key(query, "policyStatus") {
                return Ok(S3Operation::GetBucketPolicyStatus {
                    bucket: bucket.clone(),
                });
            }
            // Check for ?acl → GetBucketAcl
            if query_has_key(query, "acl") {
                return Ok(S3Operation::GetBucketAcl {
                    bucket: bucket.clone(),
                });
            }
            // Check for ?versioning → GetBucketVersioning
            if query_has_key(query, "versioning") {
                return Ok(S3Operation::GetBucketVersioning {
                    bucket: bucket.clone(),
                });
            }
            // Check for ?object-lock → GetBucketObjectLockConfiguration
            if query_has_key(query, "object-lock") {
                return Ok(S3Operation::GetBucketObjectLockConfiguration {
                    bucket: bucket.clone(),
                });
            }
            // Check for ?encryption → GetBucketEncryption
            if query_has_key(query, "encryption") {
                return Ok(S3Operation::GetBucketEncryption {
                    bucket: bucket.clone(),
                });
            }
            // Check for ?versions → ListObjectVersions
            if query_has_key(query, "versions") {
                return Ok(S3Operation::ListObjectVersions {
                    bucket: bucket.clone(),
                });
            }
            // Check for list-type=2 → V2, otherwise → V1
            let is_v2 = query_has_param(query, "list-type", "2");
            if is_v2 {
                Ok(S3Operation::ListObjectsV2 {
                    bucket: bucket.clone(),
                })
            } else {
                Ok(S3Operation::ListObjectsV1 {
                    bucket: bucket.clone(),
                })
            }
        }
        ("POST", None) => {
            if query_has_key(query, "delete") {
                Ok(S3Operation::DeleteObjects {
                    bucket: bucket.clone(),
                })
            } else {
                Ok(S3Operation::PostObject {
                    bucket: bucket.clone(),
                })
            }
        }

        // Object-level tagging (must appear before catch-all)
        ("PUT", Some(key)) if query_has_key(query, "tagging") => {
            Ok(S3Operation::PutObjectTagging {
                bucket: bucket.clone(),
                key,
            })
        }
        ("PUT", Some(key)) if query_has_key(query, "acl") => Ok(S3Operation::PutObjectAcl {
            bucket: bucket.clone(),
            key,
        }),
        ("GET", Some(key)) if query_has_key(query, "tagging") => {
            Ok(S3Operation::GetObjectTagging {
                bucket: bucket.clone(),
                key,
            })
        }
        ("GET", Some(key)) if query_has_key(query, "acl") => Ok(S3Operation::GetObjectAcl {
            bucket: bucket.clone(),
            key,
        }),
        ("DELETE", Some(key)) if query_has_key(query, "tagging") => {
            Ok(S3Operation::DeleteObjectTagging {
                bucket: bucket.clone(),
                key,
            })
        }
        ("PUT", Some(key)) if query_has_key(query, "retention") => {
            Ok(S3Operation::PutObjectRetention {
                bucket: bucket.clone(),
                key,
            })
        }
        ("GET", Some(key)) if query_has_key(query, "retention") => {
            Ok(S3Operation::GetObjectRetention {
                bucket: bucket.clone(),
                key,
            })
        }
        ("PUT", Some(key)) if query_has_key(query, "legal-hold") => {
            Ok(S3Operation::PutObjectLegalHold {
                bucket: bucket.clone(),
                key,
            })
        }
        ("GET", Some(key)) if query_has_key(query, "legal-hold") => {
            Ok(S3Operation::GetObjectLegalHold {
                bucket: bucket.clone(),
                key,
            })
        }

        // GetObjectAttributes (must appear before catch-all GET)
        ("GET", Some(key)) if query_has_key(query, "attributes") => {
            Ok(S3Operation::GetObjectAttributes {
                bucket: bucket.clone(),
                key,
            })
        }

        // Multipart upload operations (must appear before catch-all object operations)
        ("POST", Some(key)) if query_has_key(query, "uploads") => {
            Ok(S3Operation::CreateMultipartUpload {
                bucket: bucket.clone(),
                key,
            })
        }
        ("POST", Some(key)) if query_has_key(query, "uploadId") => {
            Ok(S3Operation::CompleteMultipartUpload {
                bucket: bucket.clone(),
                key,
            })
        }
        ("PUT", Some(_))
            if query_has_key(query, "uploadId") && !query_has_key(query, "partNumber") =>
        {
            Err(S3RouteRejection(S3RouteError::MultipartMethodNotAllowed))
        }
        ("PUT", Some(key)) if query_has_key(query, "partNumber") => Ok(S3Operation::UploadPart {
            bucket: bucket.clone(),
            key,
        }),
        ("DELETE", Some(key)) if query_has_key(query, "uploadId") => {
            Ok(S3Operation::AbortMultipartUpload {
                bucket: bucket.clone(),
                key,
            })
        }
        ("GET", Some(key)) if query_has_key(query, "uploadId") => Ok(S3Operation::ListParts {
            bucket: bucket.clone(),
            key,
        }),

        // Object-level operations
        ("PUT", Some(key)) => Ok(S3Operation::PutObject {
            bucket: bucket.clone(),
            key,
        }),
        ("GET", Some(key)) => Ok(S3Operation::GetObject {
            bucket: bucket.clone(),
            key,
        }),
        ("DELETE", Some(key)) => Ok(S3Operation::DeleteObject {
            bucket: bucket.clone(),
            key,
        }),
        ("HEAD", Some(key)) => Ok(S3Operation::HeadObject {
            bucket: bucket.clone(),
            key,
        }),

        (_, Some(_)) => Err(S3RouteRejection(S3RouteError::ObjectMethodNotAllowed)),
        _ => Err(S3RouteRejection(S3RouteError::MethodNotAllowed)),
    }
}

fn is_create_bucket_target(method: &str, key: Option<&str>, query: &str) -> bool {
    method == "PUT"
        && key.is_none()
        && ![
            "versioning",
            "object-lock",
            "encryption",
            "cors",
            "tagging",
            "abac",
            "lifecycle",
            "publicAccessBlock",
            "acl",
            "ownershipControls",
            "policy",
        ]
        .into_iter()
        .any(|name| query_has_key(query, name))
}

#[cfg(test)]
mod tests {
    use super::*;

    const _: fn(ResolvedS3RouteFailure) -> crate::http::DispatchedResponse =
        crate::http::contracts::routing_rejected;

    fn bucket_name(name: &str) -> BucketName {
        parse_bucket_name(name).unwrap()
    }

    #[test]
    fn s3_route_failures_carry_only_router_selected_identities() {
        let long_path = format!("/bucket/{}", "x".repeat(1025));
        for (method, path, query, expected) in [
            ("GET", "/ab/key", "", S3RouteIdentity::InvalidBucket),
            (
                "GET",
                "/bucket_name/key",
                "",
                S3RouteIdentity::MissingBucket,
            ),
            ("GET", "/bucket/%80", "", S3RouteIdentity::InvalidUri),
            ("PUT", long_path.as_str(), "", S3RouteIdentity::KeyTooLong),
            ("GET", "/bucket/%00", "", S3RouteIdentity::NullTarget),
            ("GET", "/bucket%00/key", "", S3RouteIdentity::NullTarget),
            ("FOO", "/bucket/key", "", S3RouteIdentity::BadMethod),
            ("GET", "/ab/bad%80", "", S3RouteIdentity::InvalidUri),
            ("GET", "/ab/bad%00%80", "", S3RouteIdentity::NullTarget),
            ("GET", "/AB/key", "", S3RouteIdentity::InvalidBucket),
            ("GET", "/a_/key", "", S3RouteIdentity::InvalidBucket),
            ("GET", "/ab_@/key", "", S3RouteIdentity::InvalidBucket),
            ("GET", "/ab..cd/key", "", S3RouteIdentity::MissingBucket),
            ("GET", "/abc-/key", "", S3RouteIdentity::MissingBucket),
            ("POST", "/", "", S3RouteIdentity::MethodNotAllowed),
            (
                "POST",
                "/bucket/key",
                "",
                S3RouteIdentity::ObjectMethodNotAllowed,
            ),
            (
                "PUT",
                "/bucket/key",
                "uploadId=upload",
                S3RouteIdentity::MultipartMethodNotAllowed,
            ),
        ] {
            let Err(ServiceRouteError::S3(rejection)) =
                route_service(EndpointKind::S3Only, method, path, query)
            else {
                panic!("expected an S3 routing rejection for {method} {path}?{query}");
            };
            let (identity, source) = rejection.into_parts();
            assert_eq!(identity, expected);
            assert!(
                matches!(
                    (identity, source),
                    (
                        S3RouteIdentity::InvalidBucket,
                        ServerError::InvalidBucketName { .. }
                    ) | (
                        S3RouteIdentity::MissingBucket,
                        ServerError::BucketNotFound { .. }
                    ) | (S3RouteIdentity::InvalidUri, ServerError::InvalidURI { .. })
                        | (
                            S3RouteIdentity::KeyTooLong,
                            ServerError::KeyTooLongError { .. }
                        )
                        | (
                            S3RouteIdentity::InvalidKey,
                            ServerError::InvalidRequest { .. }
                        )
                        | (
                            S3RouteIdentity::NullTarget,
                            ServerError::InvalidRequest { .. }
                        )
                        | (S3RouteIdentity::BadMethod, ServerError::BadRequest { .. })
                        | (
                            S3RouteIdentity::MethodNotAllowed,
                            ServerError::MethodNotAllowed
                        )
                        | (
                            S3RouteIdentity::ObjectMethodNotAllowed,
                            ServerError::MethodNotAllowed
                        )
                        | (
                            S3RouteIdentity::MultipartMethodNotAllowed,
                            ServerError::PutMultipartUploadMethodNotAllowed
                        )
                ),
                "router identity and source must describe the same rejection"
            );
        }
    }

    #[test]
    fn buffered_route_failure_retains_its_selected_request_context() {
        let request = |path| {
            ServiceRequest::direct(
                S3Request::new_for_test(
                    http::Method::GET,
                    path,
                    "",
                    http::HeaderMap::new(),
                    Vec::new(),
                    0,
                ),
                std::sync::Arc::from("host"),
            )
        };
        let first = request("/ab/key");
        let second = request("/cd/key");
        let Err(BufferedRouteError::S3(failure)) = route_buffered(&first) else {
            panic!("expected a route failure for the first request");
        };
        let ready = failure
            .into_ready()
            .expect("invalid bucket needs no observation");
        let (rejection, context, admission) = ready.into_parts();
        assert_eq!(rejection.into_parts().0, S3RouteIdentity::InvalidBucket);
        assert_eq!(context.wire_ids, first.context().wire_ids);
        assert_ne!(context.wire_ids, second.context().wire_ids);
        assert_eq!(context.path, first.request().path());
        assert!(admission.is_none());
    }

    #[test]
    fn oversized_route_cannot_enter_the_mapper_before_bucket_observation() {
        let request = ServiceRequest::direct(
            S3Request::new_for_test(
                http::Method::GET,
                &format!("/bucket/{}", "x".repeat(1025)),
                "",
                http::HeaderMap::new(),
                Vec::new(),
                0,
            ),
            std::sync::Arc::from("host"),
        );
        let Err(BufferedRouteError::S3(failure)) = route_buffered(&request) else {
            panic!("expected an oversized-key route failure");
        };
        assert!(failure.into_ready().is_err());
    }

    #[test]
    fn list_buckets() {
        assert_eq!(route("GET", "/", "").unwrap(), S3Operation::ListBuckets);
    }

    #[test]
    fn shared_regional_routes_s3_control_operations_before_s3() {
        let path = "/v20180820/tags/arn%3Aaws%3As3%3A%3A%3Abucket";
        assert_eq!(
            route_service(EndpointKind::SharedRegional, "GET", path, "").unwrap(),
            ServiceOperation::S3Control(S3ControlOperation::ListTagsForResource {
                bucket: bucket_name("bucket"),
            })
        );
        assert_eq!(
            route_service(EndpointKind::SharedRegional, "POST", path, "").unwrap(),
            ServiceOperation::S3Control(S3ControlOperation::TagResource {
                bucket: bucket_name("bucket"),
            })
        );
        assert_eq!(
            route_service(
                EndpointKind::SharedRegional,
                "DELETE",
                path,
                "tagKeys=env&tagKeys=security"
            )
            .unwrap(),
            ServiceOperation::S3Control(S3ControlOperation::UntagResource {
                bucket: bucket_name("bucket"),
            })
        );
    }

    #[test]
    fn s3_only_endpoint_does_not_select_s3_control_from_reserved_path() {
        let routed = route_service(
            EndpointKind::S3Only,
            "GET",
            "/v20180820/tags/arn%3Aaws%3As3%3A%3A%3Abucket",
            "",
        )
        .unwrap();
        assert!(matches!(
            routed,
            ServiceOperation::S3(S3Operation::GetObject { .. })
        ));
    }

    #[test]
    fn shared_regional_accepts_encoded_s3_control_path_separator() {
        assert!(matches!(
            route_service(
                EndpointKind::SharedRegional,
                "GET",
                "/v20180820/tags%2Farn%3Aaws%3As3%3A%3A%3Abucket",
                "",
            ),
            Ok(ServiceOperation::S3Control(
                S3ControlOperation::ListTagsForResource { .. }
            ))
        ));
    }

    #[test]
    fn create_bucket() {
        assert_eq!(
            route("PUT", "/mybucket", "").unwrap(),
            S3Operation::CreateBucket {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn delete_bucket() {
        assert_eq!(
            route("DELETE", "/mybucket", "").unwrap(),
            S3Operation::DeleteBucket {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn head_bucket() {
        assert_eq!(
            route("HEAD", "/mybucket", "").unwrap(),
            S3Operation::HeadBucket {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn get_bucket_location() {
        assert_eq!(
            route("GET", "/mybucket", "location").unwrap(),
            S3Operation::GetBucketLocation {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn list_objects_v2() {
        assert_eq!(
            route("GET", "/mybucket", "list-type=2").unwrap(),
            S3Operation::ListObjectsV2 {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn list_objects_v1_default() {
        assert_eq!(
            route("GET", "/mybucket", "").unwrap(),
            S3Operation::ListObjectsV1 {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn list_objects_v1_without_list_type() {
        assert_eq!(
            route("GET", "/mybucket", "prefix=foo").unwrap(),
            S3Operation::ListObjectsV1 {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn list_objects_v1_explicit_list_type_1() {
        assert_eq!(
            route("GET", "/mybucket", "list-type=1").unwrap(),
            S3Operation::ListObjectsV1 {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn list_objects_v2_with_other_params() {
        assert_eq!(
            route("GET", "/mybucket", "list-type=2&prefix=foo&max-keys=10").unwrap(),
            S3Operation::ListObjectsV2 {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn list_objects_v2_when_duplicate_list_type_contains_two() {
        assert_eq!(
            route("GET", "/mybucket", "list-type=1&list-type=2").unwrap(),
            S3Operation::ListObjectsV2 {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn get_bucket_trailing_slash_is_list_v1() {
        assert_eq!(
            route("GET", "/mybucket/", "").unwrap(),
            S3Operation::ListObjectsV1 {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn put_object() {
        assert_eq!(
            route("PUT", "/bucket/key.txt", "").unwrap(),
            S3Operation::PutObject {
                bucket: bucket_name("bucket"),
                key: "key.txt".to_string()
            }
        );
    }

    #[test]
    fn get_object() {
        assert_eq!(
            route("GET", "/bucket/path/to/key", "").unwrap(),
            S3Operation::GetObject {
                bucket: bucket_name("bucket"),
                key: "path/to/key".to_string()
            }
        );
    }

    #[test]
    fn delete_object() {
        assert_eq!(
            route("DELETE", "/bucket/key", "").unwrap(),
            S3Operation::DeleteObject {
                bucket: bucket_name("bucket"),
                key: "key".to_string()
            }
        );
    }

    #[test]
    fn head_object() {
        assert_eq!(
            route("HEAD", "/bucket/key", "").unwrap(),
            S3Operation::HeadObject {
                bucket: bucket_name("bucket"),
                key: "key".to_string()
            }
        );
    }

    #[test]
    fn nested_key_path() {
        assert_eq!(
            route("GET", "/bucket/a/b/c/d.txt", "").unwrap(),
            S3Operation::GetObject {
                bucket: bucket_name("bucket"),
                key: "a/b/c/d.txt".to_string()
            }
        );
    }

    #[test]
    fn method_not_allowed_root() {
        assert!(route("PUT", "/", "").is_err());
    }

    #[test]
    fn valid_bucket_names() {
        assert!(route("HEAD", "/my-bucket", "").is_ok());
        assert!(route("HEAD", "/abc", "").is_ok());
        assert!(route("HEAD", "/my.bucket.name", "").is_ok());
        assert!(route("HEAD", "/123", "").is_ok());
    }

    #[test]
    fn invalid_bucket_names() {
        // Too short
        assert!(route("HEAD", "/ab", "").is_err());
        // Too long (64 chars)
        let long = "/".to_string() + &"a".repeat(64);
        assert!(route("HEAD", &long, "").is_err());
        // Leading hyphen
        assert!(route("HEAD", "/-bucket", "").is_err());
        // Trailing hyphen
        assert!(route("HEAD", "/bucket-", "").is_err());
        // Leading dot
        assert!(route("HEAD", "/.bucket", "").is_err());
        // Trailing dot
        assert!(route("HEAD", "/bucket.", "").is_err());
        // Uppercase
        assert!(route("HEAD", "/MyBucket", "").is_err());
        // Consecutive periods
        assert!(route("HEAD", "/my..bucket", "").is_err());
        // IP address format
        assert!(route("HEAD", "/192.168.1.1", "").is_err());
        // xn-- prefix (IDN reserved)
        assert!(route("HEAD", "/xn--bucket", "").is_err());
    }

    #[test]
    fn valid_object_keys() {
        assert!(route("GET", "/bucket/a", "").is_ok());
        assert!(route("GET", "/bucket/path/to/file.txt", "").is_ok());
        assert!(route("GET", "/bucket/key with spaces", "").is_ok());
    }

    #[test]
    fn leading_slashes_keep_bucket_and_object_key_distinct() {
        assert_eq!(
            route("GET", "//bucket/key", "").unwrap(),
            route("GET", "/bucket/key", "").unwrap()
        );
        assert_eq!(
            route("GET", "/bucket//key", "").unwrap(),
            S3Operation::GetObject {
                bucket: bucket_name("bucket"),
                key: "/key".into(),
            }
        );
        let error = route("GET", "///bucket/key", "").unwrap_err();
        assert!(matches!(error, ServerError::InvalidBucketName { .. }));
    }

    #[test]
    fn object_key_allows_control_chars_except_nul() {
        assert!(route("GET", "/bucket/\u{008A}-", "").is_ok());
        assert!(route("GET", "/bucket/\u{0001}-", "").is_ok());
    }

    #[test]
    fn object_key_rejects_nul() {
        let err = route("GET", "/bucket/\0", "").unwrap_err();
        match err {
            ServerError::InvalidRequest { reason } => {
                assert_eq!(reason, "request target contains a null byte");
            }
            _ => panic!("expected InvalidRequest, got {err:?}"),
        }
    }

    #[test]
    fn key_with_trailing_slash() {
        assert_eq!(
            route("PUT", "/bucket/key/", "").unwrap(),
            S3Operation::PutObject {
                bucket: bucket_name("bucket"),
                key: "key/".to_string()
            }
        );
    }

    #[test]
    fn bucket_trailing_slash_is_bucket_op() {
        assert_eq!(
            route("HEAD", "/mybucket/", "").unwrap(),
            S3Operation::HeadBucket {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn nested_key_with_trailing_slash() {
        assert_eq!(
            route("GET", "/bucket/a/b/c/", "").unwrap(),
            S3Operation::GetObject {
                bucket: bucket_name("bucket"),
                key: "a/b/c/".to_string()
            }
        );
    }

    #[test]
    fn object_key_too_long() {
        let long_key = "k".repeat(1025);
        let path = format!("/bucket/{long_key}");
        assert!(route("GET", &path, "").is_err());
    }

    #[test]
    fn delete_objects_post_with_delete_query() {
        assert_eq!(
            route("POST", "/mybucket", "delete").unwrap(),
            S3Operation::DeleteObjects {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn delete_objects_post_with_delete_query_and_other_params() {
        assert_eq!(
            route("POST", "/mybucket", "delete&foo=bar").unwrap(),
            S3Operation::DeleteObjects {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn post_object() {
        assert_eq!(
            route("POST", "/mybucket", "").unwrap(),
            S3Operation::PostObject {
                bucket: bucket_name("mybucket")
            }
        );
        assert_eq!(
            route("POST", "/mybucket", "foo=bar").unwrap(),
            S3Operation::PostObject {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn list_object_versions() {
        assert_eq!(
            route("GET", "/mybucket", "versions").unwrap(),
            S3Operation::ListObjectVersions {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn list_object_versions_with_params() {
        assert_eq!(
            route("GET", "/mybucket", "versions&prefix=foo&max-keys=10").unwrap(),
            S3Operation::ListObjectVersions {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn put_bucket_versioning() {
        assert_eq!(
            route("PUT", "/mybucket", "versioning").unwrap(),
            S3Operation::PutBucketVersioning {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn get_bucket_versioning() {
        assert_eq!(
            route("GET", "/mybucket", "versioning").unwrap(),
            S3Operation::GetBucketVersioning {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn put_bucket_object_lock_configuration() {
        assert_eq!(
            route("PUT", "/mybucket", "object-lock").unwrap(),
            S3Operation::PutBucketObjectLockConfiguration {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn get_bucket_object_lock_configuration() {
        assert_eq!(
            route("GET", "/mybucket", "object-lock").unwrap(),
            S3Operation::GetBucketObjectLockConfiguration {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn put_bucket_encryption() {
        assert_eq!(
            route("PUT", "/mybucket", "encryption").unwrap(),
            S3Operation::PutBucketEncryption {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn get_bucket_encryption() {
        assert_eq!(
            route("GET", "/mybucket", "encryption").unwrap(),
            S3Operation::GetBucketEncryption {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn delete_bucket_encryption() {
        assert_eq!(
            route("DELETE", "/mybucket", "encryption").unwrap(),
            S3Operation::DeleteBucketEncryption {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn put_bucket_cors() {
        assert_eq!(
            route("PUT", "/mybucket", "cors").unwrap(),
            S3Operation::PutBucketCors {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn get_bucket_cors() {
        assert_eq!(
            route("GET", "/mybucket", "cors").unwrap(),
            S3Operation::GetBucketCors {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn delete_bucket_cors() {
        assert_eq!(
            route("DELETE", "/mybucket", "cors").unwrap(),
            S3Operation::DeleteBucketCors {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn put_bucket_lifecycle() {
        assert_eq!(
            route("PUT", "/mybucket", "lifecycle").unwrap(),
            S3Operation::PutBucketLifecycle {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn get_bucket_lifecycle() {
        assert_eq!(
            route("GET", "/mybucket", "lifecycle").unwrap(),
            S3Operation::GetBucketLifecycle {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn delete_bucket_lifecycle() {
        assert_eq!(
            route("DELETE", "/mybucket", "lifecycle").unwrap(),
            S3Operation::DeleteBucketLifecycle {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn options_bucket() {
        assert_eq!(
            route("OPTIONS", "/mybucket", "").unwrap(),
            S3Operation::OptionsRequest {
                bucket: bucket_name("mybucket"),
                key: None,
            }
        );
    }

    #[test]
    fn options_bucket_with_key() {
        assert_eq!(
            route("OPTIONS", "/mybucket/path/to/key", "").unwrap(),
            S3Operation::OptionsRequest {
                bucket: bucket_name("mybucket"),
                key: Some("path/to/key".to_string()),
            }
        );
    }

    #[test]
    fn put_bucket_versioning_takes_priority_over_create() {
        // PUT /bucket?versioning should be PutBucketVersioning, not CreateBucket
        assert_eq!(
            route("PUT", "/mybucket", "versioning").unwrap(),
            S3Operation::PutBucketVersioning {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn put_bucket_encryption_takes_priority_over_create() {
        assert_eq!(
            route("PUT", "/mybucket", "encryption").unwrap(),
            S3Operation::PutBucketEncryption {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn put_bucket_public_access_block() {
        assert_eq!(
            route("PUT", "/mybucket", "publicAccessBlock").unwrap(),
            S3Operation::PutBucketPublicAccessBlock {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn get_bucket_public_access_block() {
        assert_eq!(
            route("GET", "/mybucket", "publicAccessBlock").unwrap(),
            S3Operation::GetBucketPublicAccessBlock {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn delete_bucket_public_access_block() {
        assert_eq!(
            route("DELETE", "/mybucket", "publicAccessBlock").unwrap(),
            S3Operation::DeleteBucketPublicAccessBlock {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn put_bucket_acl() {
        assert_eq!(
            route("PUT", "/mybucket", "acl").unwrap(),
            S3Operation::PutBucketAcl {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn get_bucket_acl() {
        assert_eq!(
            route("GET", "/mybucket", "acl").unwrap(),
            S3Operation::GetBucketAcl {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn put_bucket_ownership_controls() {
        assert_eq!(
            route("PUT", "/mybucket", "ownershipControls").unwrap(),
            S3Operation::PutBucketOwnershipControls {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn get_bucket_ownership_controls() {
        assert_eq!(
            route("GET", "/mybucket", "ownershipControls").unwrap(),
            S3Operation::GetBucketOwnershipControls {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn put_bucket_abac() {
        assert_eq!(
            route("PUT", "/mybucket", "abac").unwrap(),
            S3Operation::PutBucketAbac {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn get_bucket_abac() {
        assert_eq!(
            route("GET", "/mybucket", "abac").unwrap(),
            S3Operation::GetBucketAbac {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn delete_bucket_ownership_controls() {
        assert_eq!(
            route("DELETE", "/mybucket", "ownershipControls").unwrap(),
            S3Operation::DeleteBucketOwnershipControls {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn put_bucket_policy() {
        assert_eq!(
            route("PUT", "/mybucket", "policy").unwrap(),
            S3Operation::PutBucketPolicy {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn get_bucket_policy() {
        assert_eq!(
            route("GET", "/mybucket", "policy").unwrap(),
            S3Operation::GetBucketPolicy {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn get_bucket_policy_status() {
        assert_eq!(
            route("GET", "/mybucket", "policyStatus").unwrap(),
            S3Operation::GetBucketPolicyStatus {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn delete_bucket_policy() {
        assert_eq!(
            route("DELETE", "/mybucket", "policy").unwrap(),
            S3Operation::DeleteBucketPolicy {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn get_object_attributes() {
        assert_eq!(
            route("GET", "/mybucket/mykey", "attributes").unwrap(),
            S3Operation::GetObjectAttributes {
                bucket: bucket_name("mybucket"),
                key: "mykey".to_string()
            }
        );
    }

    #[test]
    fn get_object_attributes_with_version() {
        assert_eq!(
            route("GET", "/mybucket/mykey", "attributes&versionId=123").unwrap(),
            S3Operation::GetObjectAttributes {
                bucket: bucket_name("mybucket"),
                key: "mykey".to_string()
            }
        );
    }

    #[test]
    fn get_object_without_attributes_is_get_object() {
        assert_eq!(
            route("GET", "/mybucket/mykey", "").unwrap(),
            S3Operation::GetObject {
                bucket: bucket_name("mybucket"),
                key: "mykey".to_string()
            }
        );
    }

    #[test]
    fn put_object_retention_takes_priority_over_put_object() {
        assert_eq!(
            route("PUT", "/mybucket/mykey", "retention&versionId=123").unwrap(),
            S3Operation::PutObjectRetention {
                bucket: bucket_name("mybucket"),
                key: "mykey".to_string()
            }
        );
    }

    #[test]
    fn get_object_retention_takes_priority_over_get_object() {
        assert_eq!(
            route("GET", "/mybucket/mykey", "retention").unwrap(),
            S3Operation::GetObjectRetention {
                bucket: bucket_name("mybucket"),
                key: "mykey".to_string()
            }
        );
    }

    #[test]
    fn put_object_legal_hold_takes_priority_over_put_object() {
        assert_eq!(
            route("PUT", "/mybucket/mykey", "legal-hold").unwrap(),
            S3Operation::PutObjectLegalHold {
                bucket: bucket_name("mybucket"),
                key: "mykey".to_string()
            }
        );
    }

    #[test]
    fn get_object_legal_hold_takes_priority_over_get_object() {
        assert_eq!(
            route("GET", "/mybucket/mykey", "legal-hold").unwrap(),
            S3Operation::GetObjectLegalHold {
                bucket: bucket_name("mybucket"),
                key: "mykey".to_string()
            }
        );
    }

    #[test]
    fn unknown_bucket_query_still_falls_through_to_list_objects() {
        assert_eq!(
            route("GET", "/mybucket", "foo=bar").unwrap(),
            S3Operation::ListObjectsV1 {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn unknown_object_query_still_falls_through_to_put_object() {
        assert_eq!(
            route("PUT", "/mybucket/mykey", "foo=bar").unwrap(),
            S3Operation::PutObject {
                bucket: bucket_name("mybucket"),
                key: "mykey".to_string()
            }
        );
    }

    // ── Multipart upload routing tests ───────────────────────────────

    #[test]
    fn create_multipart_upload() {
        assert_eq!(
            route("POST", "/mybucket/mykey", "uploads").unwrap(),
            S3Operation::CreateMultipartUpload {
                bucket: bucket_name("mybucket"),
                key: "mykey".to_string()
            }
        );
    }

    #[test]
    fn create_multipart_upload_nested_key() {
        assert_eq!(
            route("POST", "/mybucket/a/b/c.txt", "uploads").unwrap(),
            S3Operation::CreateMultipartUpload {
                bucket: bucket_name("mybucket"),
                key: "a/b/c.txt".to_string()
            }
        );
    }

    #[test]
    fn upload_part() {
        assert_eq!(
            route("PUT", "/mybucket/mykey", "partNumber=1&uploadId=abc").unwrap(),
            S3Operation::UploadPart {
                bucket: bucket_name("mybucket"),
                key: "mykey".to_string()
            }
        );
    }

    #[test]
    fn upload_part_just_part_number() {
        // partNumber alone routes to UploadPart (uploadId validation happens in dispatch)
        assert_eq!(
            route("PUT", "/mybucket/mykey", "partNumber=5").unwrap(),
            S3Operation::UploadPart {
                bucket: bucket_name("mybucket"),
                key: "mykey".to_string()
            }
        );
    }

    #[test]
    fn put_multipart_upload_without_part_number_is_method_not_allowed() {
        assert!(matches!(
            route("PUT", "/mybucket/mykey", "uploadId=abc"),
            Err(ServerError::PutMultipartUploadMethodNotAllowed)
        ));
    }

    #[test]
    fn complete_multipart_upload() {
        assert_eq!(
            route("POST", "/mybucket/mykey", "uploadId=abc123").unwrap(),
            S3Operation::CompleteMultipartUpload {
                bucket: bucket_name("mybucket"),
                key: "mykey".to_string()
            }
        );
    }

    #[test]
    fn abort_multipart_upload() {
        assert_eq!(
            route("DELETE", "/mybucket/mykey", "uploadId=abc123").unwrap(),
            S3Operation::AbortMultipartUpload {
                bucket: bucket_name("mybucket"),
                key: "mykey".to_string()
            }
        );
    }

    #[test]
    fn list_multipart_uploads() {
        assert_eq!(
            route("GET", "/mybucket", "uploads").unwrap(),
            S3Operation::ListMultipartUploads {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn list_multipart_uploads_with_params() {
        assert_eq!(
            route("GET", "/mybucket", "uploads&prefix=foo&max-uploads=10").unwrap(),
            S3Operation::ListMultipartUploads {
                bucket: bucket_name("mybucket")
            }
        );
    }

    #[test]
    fn list_parts() {
        assert_eq!(
            route("GET", "/mybucket/mykey", "uploadId=abc123").unwrap(),
            S3Operation::ListParts {
                bucket: bucket_name("mybucket"),
                key: "mykey".to_string()
            }
        );
    }

    #[test]
    fn list_parts_with_params() {
        assert_eq!(
            route(
                "GET",
                "/mybucket/mykey",
                "uploadId=abc&part-number-marker=5&max-parts=10"
            )
            .unwrap(),
            S3Operation::ListParts {
                bucket: bucket_name("mybucket"),
                key: "mykey".to_string()
            }
        );
    }

    // ── Multipart precedence tests ───────────────────────────────────

    #[test]
    fn post_uploads_takes_priority_over_catch_all() {
        // POST /bucket/key?uploads → CreateMultipartUpload, not a generic POST
        assert_eq!(
            route("POST", "/mybucket/mykey", "uploads").unwrap(),
            S3Operation::CreateMultipartUpload {
                bucket: bucket_name("mybucket"),
                key: "mykey".to_string()
            }
        );
    }

    #[test]
    fn put_part_number_takes_priority_over_put_object() {
        // PUT /bucket/key?partNumber=1 → UploadPart, not PutObject
        assert_eq!(
            route("PUT", "/mybucket/mykey", "partNumber=1").unwrap(),
            S3Operation::UploadPart {
                bucket: bucket_name("mybucket"),
                key: "mykey".to_string()
            }
        );
    }

    #[test]
    fn delete_upload_id_takes_priority_over_delete_object() {
        // DELETE /bucket/key?uploadId=x → AbortMultipartUpload, not DeleteObject
        assert_eq!(
            route("DELETE", "/mybucket/mykey", "uploadId=x").unwrap(),
            S3Operation::AbortMultipartUpload {
                bucket: bucket_name("mybucket"),
                key: "mykey".to_string()
            }
        );
    }

    #[test]
    fn get_upload_id_takes_priority_over_get_object() {
        // GET /bucket/key?uploadId=x → ListParts, not GetObject
        assert_eq!(
            route("GET", "/mybucket/mykey", "uploadId=x").unwrap(),
            S3Operation::ListParts {
                bucket: bucket_name("mybucket"),
                key: "mykey".to_string()
            }
        );
    }

    #[test]
    fn get_uploads_bucket_level_takes_priority_over_list_objects() {
        // GET /bucket?uploads → ListMultipartUploads, not ListObjectsV1
        assert_eq!(
            route("GET", "/mybucket", "uploads").unwrap(),
            S3Operation::ListMultipartUploads {
                bucket: bucket_name("mybucket")
            }
        );
    }
}
