// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! The sealed result of selecting a wire identity. Neither HTTP helpers nor
//! renderers can manufacture an identity, substitute its source, or move it to
//! another operation/stage. The original error outlives serialization.

use super::*;
use crate::http::ErrorDiagnostic;

mod conversion;
mod handoff;
use conversion::failed as conversion_failed;
use conversion::ConversionContext;
pub(in crate::http) use conversion::ConversionFailure;
pub use handoff::DispatchedResponse;
pub(in crate::http) use handoff::{prime, s3_response_to_hyper, ResponseOwner, ResponseTraceMeta};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Channel {
    OrdinaryXml,
    EmptyNotModified,
    EmptyRouting,
    AbortStream,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Identity {
    ExecutionPressure,
    ConditionalConflict,
    ExecutionInternal,
    GetEncryptionHeader,
    GetCustomerHeader(crate::http::encryption::HeaderIdentity),
    GetEncryption(server_core::error::GetEncryptionError),
    PutEncryption(put::EncryptionIdentity),
    GetVersionId,
    GetSelection(server_core::error::GetSelectionError),
    GetUnsupportedRequester,
    GetMissingBucket,
    GetOwnerMismatch,
    GetLiveDenied,
    GetExplicitObjectDeny,
    GetMissingKey,
    GetMissingVersion,
    GetCurrentMarker,
    GetMarkerVersion,
    GetHidden,
    GetExplicitListDeny,
    GetInvalidPartNumber,
    GetInvalidRange,
    PutValidation(PutValidationError),
    PutAcl(put::acl::Identity),
    PutMetadata(put::metadata::MetadataIdentity),
    PutTags(server_core::error::PutTagError),
    PutChecksum(put::checksums::ChecksumIdentity),
    StreamingMode(super::super::serve::ChunkedModeIdentity),
    InvalidChunkSize,
    MalformedChunkedBody,
    DecodedBodyShortfall,
    DecodedBodyOverrun,
    TrailerChunkOverrun,
    BodyRead(crate::http::serve::BodyReadFailureKind),
    BodyCollection(crate::http::serve::BodyCollectionIdentity),
    PresignedRawIncompleteBody,
    PresignedPayloadHashMismatch,
    CredentialRegion,
    BucketRegion,
    Auth(AuthIdentity),
    PreconditionFailed,
    WriteSubjectMissing,
    NotModified,
    Xml(XmlIdentity),
    Routing(crate::http::router::S3RouteIdentity),
    InvariantInternal,
    CommittedReadFailure,
    CommittedWorkerFailure,
    ConversionInternal,
}

// Every admitted raw XML source has an explicit identity. In particular there
// is no catch-all ServerError identity and no legacy contention projection.
macro_rules! source_identities {
    ($identity:ident, $selector:ident, $source:ty; $($name:ident => $pattern:pat),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum $identity { $($name),+ }

        fn $selector(error: &$source) -> Option<$identity> {
            match error {
                $($pattern => Some($identity::$name),)+
                _ => None,
            }
        }
    };
}

source_identities! {
    XmlIdentity, xml_identity, ServerError;
    AccessDenied => ServerError::AccessDenied,
    ObjectLockProtected => ServerError::ObjectLockProtectedAccessDenied,
    BucketNotFound => ServerError::BucketNotFound { .. },
    InvalidRequest => ServerError::InvalidRequest { .. },
    MissingContentLength => ServerError::MissingContentLength,
    ContentSha256Mismatch => ServerError::XAmzContentSHA256Mismatch { .. },
    ObjectTooLarge => ServerError::ObjectTooLarge { .. },
    IncompleteBody => ServerError::IncompleteBody,
    MalformedTrailer => ServerError::MalformedTrailerError { .. },
    UnsupportedStreamingToken => ServerError::UnsupportedStreamingToken { .. },
    StoreInternal => ServerError::Store(_),
    BucketSnapshotInternal => ServerError::BucketSnapshotLoad(_),
    ObjectReadInternal => ServerError::ObjectRead(_),
    StreamUploadInternal => ServerError::StreamUpload(_),
    DirectPutInternal => ServerError::DirectPut(_),
    ErasureCodingInternal => ServerError::Ec(_),
    MetadataBlobInternal => ServerError::MetadataBlobError { .. },
    Internal => ServerError::InternalError { .. },
    Integrity => ServerError::IntegrityError { .. },
    IdentityProvider => ServerError::IdentityProvider(_),
    ProtocolAdmissionPressure => ServerError::SlowDown,
}

pub(super) fn routing_rejected(
    failure: crate::http::router::ResolvedS3RouteFailure,
) -> DispatchedResponse {
    let (identity, source, context, admission, response) =
        S3Response::routing_rejected(failure).into_parts();
    let contract = Contract::protocol_context(&context.path, admission, &context);
    let authority = contract.authority(Stage::Routing);
    finish_selected(
        &authority,
        Arc::new(source),
        (Identity::Routing(identity), response),
        policy_for(&context.wire_ids),
        None,
        None,
    )
}

// MissingAuth is consumed into the anonymous principal. Header credential
// region and identity-provider failures have distinct owners/projections in
// authenticate_with_payload_check_for_service. They are
// deliberately not generic Auth pass-through identities here.
source_identities! {
    AuthIdentity, auth_identity, auth::AuthError;
    MalformedAuthorization => auth::AuthError::MalformedAuth,
    MalformedAuthorizationComponents => auth::AuthError::MalformedAuthComponents,
    MalformedSignedHeaders => auth::AuthError::MalformedSignedHeaders,
    UnsupportedAuthorization => auth::AuthError::UnsupportedAuthType,
    MissingQueryParameter => auth::AuthError::MissingQueryParam { .. },
    InvalidQueryParameter => auth::AuthError::InvalidQueryParam { .. },
    QueryCredentialRegion => auth::AuthError::InvalidQueryCredentialRegion { .. },
    QueryCredentialService => auth::AuthError::InvalidQueryCredentialService { .. },
    HeaderCredentialService => auth::AuthError::InvalidHeaderCredentialService { .. },
    CredentialScope => auth::AuthError::InvalidCredentialScope { .. },
    CredentialScopeRegion => auth::AuthError::InvalidCredentialScopeRegion { .. },
    CredentialScopeService => auth::AuthError::InvalidCredentialScopeService { .. },
    UnknownAccessKey => auth::AuthError::UnknownAccessKey { .. },
    SessionTokenKeyRingUnavailable => auth::AuthError::SessionTokenKeyRingUnavailable,
    DuplicateAuthorization => auth::AuthError::DuplicateAuthorizationHeader,
    MultipleMechanisms => auth::AuthError::MultipleAuthMechanisms { .. },
    AccessDenied => auth::AuthError::AccessDenied,
    SignatureMismatchWithDiagnostics => auth::AuthError::SignatureMismatch { diagnostics: Some(_) },
    SignatureMismatchWithoutDiagnostics => auth::AuthError::SignatureMismatch { diagnostics: None },
    UnexpectedToken => auth::AuthError::UnexpectedSecurityToken { .. },
    ExpiredToken => auth::AuthError::ExpiredToken,
    ExpiredSessionToken => auth::AuthError::ExpiredSessionToken { .. },
    MissingSignedHeader => auth::AuthError::MissingSignedHeader { .. },
    RequestExpired => auth::AuthError::RequestExpired,
    PresignedRequestExpired => auth::AuthError::PresignedRequestExpired { .. },
    RequestNotYetValid => auth::AuthError::RequestNotYetValid { .. },
    UnsignedHeaders => auth::AuthError::UnsignedHeaders { .. },
}

#[derive(Clone, Copy)]
pub(super) enum InvariantPolicy {
    Panic,
    FailClosed,
}

impl InvariantPolicy {
    const fn current() -> Self {
        if cfg!(debug_assertions) {
            Self::Panic
        } else {
            Self::FailClosed
        }
    }
}

/// Immutable, owned mapping evidence, retained by the response and its workers.
/// All fields and constructors are private to this mapping boundary.
pub(in crate::http) struct MappedFailure {
    source: Arc<ServerError>,
    _worker_panic: Option<super::super::OutgoingWorkerPanic>,
    _conversion: Option<ConversionContext>,
    _admission_failure: Option<super::AdmissionFailure>,
    _request_worker: Option<Arc<tokio::task::JoinError>>,
    stage: Stage,
    identity: Identity,
    channel: Channel,
    diagnostic: super::super::response::ErrorDiagnostic,
    // Release the source/diagnostic before the context's admission owner.
    contract: Arc<Contract>,
    // Last: notify only after source, worker payload and admission owners drop.
    #[cfg(test)]
    _release: Option<super::testing::MappedRelease>,
}

#[cfg(test)]
pub(in crate::http) struct Observation {
    pub(in crate::http) phase: &'static str,
    pub(in crate::http) profile: String,
    pub(in crate::http) stage: String,
    pub(in crate::http) identity: String,
    pub(in crate::http) channel: String,
    pub(in crate::http) wire_status: u16,
    pub(in crate::http) source_code: &'static str,
    pub(in crate::http) evaluation_matches: bool,
    pub(in crate::http) source: std::sync::Weak<ServerError>,
    pub(in crate::http) conversion_source: Option<std::sync::Weak<ConversionFailure>>,
    pub(in crate::http) admission_failure: Option<&'static str>,
    pub(in crate::http) request_worker: Option<std::sync::Weak<tokio::task::JoinError>>,
}

impl MappedFailure {
    pub(in crate::http) fn diagnostic(&self) -> &ErrorDiagnostic {
        &self.diagnostic
    }
    #[cfg(test)]
    pub(in crate::http) fn test_observation(&self) -> Observation {
        Observation {
            phase: "mapped",
            profile: format!("{:?}", self.contract.profile),
            stage: format!("{:?}", self.stage),
            identity: format!("{:?}", self.identity),
            channel: format!("{:?}", self.channel),
            wire_status: self.diagnostic.status_code,
            source_code: self.source.s3_error_code(),
            evaluation_matches: matches!(self.source.as_ref(), ServerError::EvaluatedCondition(evaluation) if self.contract.matches_evaluation(evaluation)),
            source: Arc::downgrade(&self.source),
            request_worker: self._request_worker.as_ref().map(Arc::downgrade),
            admission_failure: self
                ._admission_failure
                .as_ref()
                .map(super::AdmissionFailure::label),
            conversion_source: self
                ._conversion
                .as_ref()
                .map(|context| Arc::downgrade(&context._source)),
        }
    }

    pub(in crate::http) fn is_xml(&self) -> bool {
        self.channel == Channel::OrdinaryXml
    }

    pub(in crate::http) fn observe(&self, outcome: &'static str) {
        #[cfg(test)]
        {
            let mut observation = self.test_observation();
            observation.phase = outcome;
            super::testing::lifecycle(self.contract.context.wire_ids.host_id(), observation);
        }
        let _ = observability::event_in_context(
            self.contract.trace(),
            super::super::TRACE_TARGET,
            "mapped_error_lifetime",
            Some(format_args!(
                "request_id={} profile={:?} stage={:?} identity={:?} channel={:?} status={} cause_label={} outcome={outcome}",
                self.contract.context.wire_ids.request_id(), self.contract.profile, self.stage,
                self.identity, self.channel, self.diagnostic.status_code,
                self.source.diagnostic_cause_label(),
            )),
        );
    }
}

fn select_execution(
    authority: &Authority,
    failure: &server_core::error::ExecutionFailure,
) -> Option<(Identity, ServerError)> {
    use server_core::error::{ExecutionCause, UnconditionalCause};

    let contract = &authority.contract;
    if !contract.supports_object_stage(authority.stage) {
        return None;
    }
    Some(match failure.cause() {
        ExecutionCause::Common(UnconditionalCause::Pressure) => {
            if !matches!(
                authority.stage,
                Stage::Admission | Stage::Execution | Stage::RequestBody | Stage::OutgoingPreflight
            ) {
                return None;
            }
            (Identity::ExecutionPressure, ServerError::SlowDown)
        }
        ExecutionCause::ConditionalConflict(proof) => {
            let Some(ConditionalRequest::Write {
                execution,
                bucket,
                key,
                condition,
            }) = &contract.conditional_request
            else {
                return None;
            };
            if authority.stage != Stage::Execution
                || !proof.matches_execution(execution, bucket, key, condition)
            {
                return None;
            }
            let (key, condition) = proof.subject();
            (
                Identity::ConditionalConflict,
                ServerError::ConditionalRequestConflict {
                    key: key.to_owned(),
                    condition,
                },
            )
        }
        ExecutionCause::Common(
            UnconditionalCause::OutcomeUnconfirmed
            | UnconditionalCause::RecoveryPending
            | UnconditionalCause::InternalFailure,
        ) => (
            Identity::ExecutionInternal,
            ServerError::InternalError {
                reason: "execution failure (retained diagnostic source)".to_string(),
            },
        ),
    })
}

fn select_response(authority: &Authority, source: &ServerError) -> Option<(Identity, S3Response)> {
    use server_core::conditional::ConditionalOutcome;

    let contract = &authority.contract;
    let ids = &contract.context.wire_ids;
    let xml = |error: &ServerError| S3Response::error_with_ids(error, &contract.resource, ids);
    let identity = match source {
        ServerError::Execution(failure) => {
            let (identity, input) = select_execution(authority, failure)?;
            return Some((identity, xml(&input)));
        }
        ServerError::EvaluatedCondition(evaluation) => {
            if authority.stage != Stage::Execution || !contract.matches_evaluation(evaluation) {
                return None;
            }
            return Some(match evaluation.outcome() {
                ConditionalOutcome::NotModified {
                    etag,
                    last_modified,
                } => (
                    Identity::NotModified,
                    S3Response::not_modified(etag, last_modified),
                ),
                ConditionalOutcome::PreconditionFailed(condition) => (
                    Identity::PreconditionFailed,
                    S3Response::precondition_failed_with_ids(condition, ids),
                ),
                ConditionalOutcome::MissingWriteSubject { bucket, key } => (
                    Identity::WriteSubjectMissing,
                    xml(&ServerError::ObjectNotFound {
                        bucket: bucket.to_owned(),
                        key: key.to_owned(),
                    }),
                ),
            });
        }
        _ if !contract.permits(authority.stage, source) => return None,
        ServerError::WrongRegion { .. } => match authority.stage {
            Stage::Authentication => Identity::CredentialRegion,
            Stage::Admission => Identity::BucketRegion,
            _ => return None,
        },
        ServerError::Auth(error) => Identity::Auth(auth_identity(error)?),
        _ => Identity::Xml(xml_identity(source)?),
    };
    Some((identity, xml(source)))
}

/// Post-handoff failures have an abort channel, never a replacement document.
/// The worker owns the failure variant; this constructor chooses the immutable
/// identity and retains even an opaque panic payload through transport teardown.
pub(super) fn aborted(
    signal: &super::transport::CommitSignal,
    failure: super::super::ReadWorkerFailure,
    status: u16,
) -> Arc<MappedFailure> {
    use super::super::ReadWorkerFailure;
    let (source, worker_panic, identity) = match failure {
        ReadWorkerFailure::Read(source) => (source, None, Identity::CommittedReadFailure),
        ReadWorkerFailure::Panic(payload) => (
            ServerError::InternalError {
                reason: "response read worker panicked".to_string(),
            },
            Some(payload),
            Identity::CommittedWorkerFailure,
        ),
        ReadWorkerFailure::Terminated => (
            ServerError::InternalError {
                reason: "response read worker terminated without a terminal outcome".to_string(),
            },
            None,
            Identity::CommittedWorkerFailure,
        ),
    };
    let diagnostic = ErrorDiagnostic {
        status_code: status,
        error_code: source.s3_error_code(),
        cause_label: source.diagnostic_cause_label(),
        cause_chain: source.diagnostic_cause_chain(),
    };
    let mapped = Arc::new(MappedFailure {
        source: Arc::new(source),
        _worker_panic: worker_panic,
        _conversion: None,
        _admission_failure: None,
        _request_worker: None,
        #[cfg(test)]
        _release: super::testing::take_mapped_release(signal.contract.context.wire_ids.host_id()),
        stage: Stage::CommittedBody,
        identity,
        channel: Channel::AbortStream,
        diagnostic,
        contract: Arc::clone(&signal.contract),
    });
    #[cfg(test)]
    super::testing::mapped_created(
        mapped.contract.context.wire_ids.host_id(),
        mapped.test_observation(),
    );
    mapped.observe("body_aborted");
    mapped
}

pub(super) fn render(authority: &Authority, source: Arc<ServerError>) -> DispatchedResponse {
    #[cfg(test)]
    let source = if authority.stage == Stage::Execution {
        super::testing::take_execution_source(authority.contract.context.wire_ids.host_id())
            .unwrap_or(source)
    } else {
        source
    };
    render_with_policy(
        authority,
        source,
        policy_for(&authority.contract.context.wire_ids),
        None,
        None,
    )
}

fn policy_for(wire_ids: &WireResponseIds) -> InvariantPolicy {
    let policy = InvariantPolicy::current();
    #[cfg(test)]
    let policy = if super::testing::production_policy(wire_ids.host_id()) {
        InvariantPolicy::FailClosed
    } else {
        policy
    };
    let _ = wire_ids;
    policy
}

pub(super) fn admission_failed(
    authority: &Authority,
    failure: super::AdmissionFailure,
) -> DispatchedResponse {
    render_with_policy(
        authority,
        Arc::new(ServerError::SlowDown),
        InvariantPolicy::current(),
        Some(failure),
        None,
    )
}

pub(super) fn worker_failed(
    contract: &Arc<Contract>,
    failure: tokio::task::JoinError,
) -> DispatchedResponse {
    render_with_policy(
        &contract.authority(Stage::Worker),
        Arc::new(ServerError::InternalError {
            reason: "request worker failed".to_string(),
        }),
        policy_for(&contract.context.wire_ids),
        None,
        Some(Arc::new(failure)),
    )
}

pub(super) fn body_collection_rejected(
    failure: crate::http::serve::BodyCollectionFailure,
    admission: Option<crate::http::HttpRequestAdmission>,
    context: &ResponseTraceMeta,
) -> DispatchedResponse {
    let contract = Contract::protocol_context("", admission, context);
    let authority = contract.authority(Stage::RequestBody);
    let identity = Identity::BodyCollection(failure.identity());
    let source = failure.into_source();
    let response = S3Response::error_with_ids(&source, "", &contract.context.wire_ids);
    finish_selected(
        &authority,
        Arc::new(source),
        (identity, response),
        policy_for(&contract.context.wire_ids),
        None,
        None,
    )
}

fn invariant(
    authority: &Authority,
    source: &ServerError,
    policy: InvariantPolicy,
    reason: &'static str,
) -> Identity {
    let _ = observability::event(
        super::super::TRACE_TARGET,
        "error_contract_invariant",
        Some(format_args!(
            "profile={:?} stage={:?} code={} cause_label={} reason={reason}",
            authority.contract.profile,
            authority.stage,
            source.s3_error_code(),
            source.diagnostic_cause_label(),
        )),
    );
    assert!(
        matches!(policy, InvariantPolicy::FailClosed),
        "error contract rejected {:?} at {:?}: {} ({reason})",
        authority.contract.profile,
        authority.stage,
        source.s3_error_code()
    );
    Identity::InvariantInternal
}

pub(super) fn put_encryption_failed(failure: &put::PutEncryptionFailure) -> DispatchedResponse {
    let (authority, identity, response) = failure.response();
    finish_selected(
        &authority,
        Arc::clone(failure.source()),
        (Identity::PutEncryption(identity), response),
        policy_for(&authority.contract.context.wire_ids),
        None,
        None,
    )
}

fn get_denial_identity(denial: &crate::coordinator::GetListingDenial) -> Identity {
    use crate::coordinator::GetListingDenial::*;
    match denial {
        Hidden => Identity::GetHidden,
        Explicit { .. } => Identity::GetExplicitListDeny,
    }
}

pub(super) fn get_admission_failed(
    failure: super::buffered::GetAdmissionFailure,
) -> DispatchedResponse {
    use super::buffered::GetAdmissionError;
    use crate::coordinator::GetBucketRejection;
    let (contract, error) = failure.into_parts();
    let ids = &contract.context.wire_ids;
    let (identity, source, response) = match error {
        GetAdmissionError::Requester(auth::UnsupportedAuthorizationIdentity) => {
            let source = ServerError::AccessDenied;
            let response = S3Response::error_with_ids(&source, &contract.resource, ids);
            (Identity::GetUnsupportedRequester, source, response)
        }
        GetAdmissionError::Listing(denial) => {
            let (source, response) = S3Response::get_listing_denied(&denial, ids);
            (get_denial_identity(&denial), source, response)
        }
        GetAdmissionError::Bucket(rejection) => {
            let identity = match &rejection {
                GetBucketRejection::Missing { .. } => Identity::GetMissingBucket,
                GetBucketRejection::OwnerMismatch { .. } => Identity::GetOwnerMismatch,
            };
            let source = ServerError::from(rejection);
            let response = S3Response::error_with_ids(&source, &contract.resource, ids);
            (identity, source, response)
        }
    };
    finish_selected(
        &contract.authority(Stage::Admission),
        Arc::new(source),
        (identity, response),
        policy_for(ids),
        None,
        None,
    )
}

pub(super) fn get_execution_failed(
    failure: super::buffered::GetExecutionFailure,
) -> DispatchedResponse {
    let (contract, error) = failure.into_parts();
    use super::buffered::GetExecutionError;
    let (identity, source) = match error {
        GetExecutionError::Lookup(failure) => {
            use crate::coordinator::GetLookupOutcome::*;
            let identity = match failure.outcome() {
                MissingKey { .. } => Identity::GetMissingKey,
                MissingVersion { .. } => Identity::GetMissingVersion,
                CurrentMarker { .. } => Identity::GetCurrentMarker,
                MarkerVersion { .. } => Identity::GetMarkerVersion,
                Denied(denial) => get_denial_identity(denial),
                LiveDenied => Identity::GetLiveDenied,
                ExplicitObjectDeny { .. } => Identity::GetExplicitObjectDeny,
            };
            let (source, response) =
                S3Response::get_lookup_error(failure, &contract.context.wire_ids);
            return finish_selected(
                &contract.authority(Stage::Execution),
                Arc::new(source),
                (identity, response),
                policy_for(&contract.context.wire_ids),
                None,
                None,
            );
        }
        GetExecutionError::Encryption(error) => (
            Identity::GetEncryption(error),
            ServerError::GetEncryption(error),
        ),
        GetExecutionError::Part(part) => (Identity::GetInvalidPartNumber, part.into()),
        GetExecutionError::Range(range) => (Identity::GetInvalidRange, range.into()),
    };
    let source = Arc::new(source);
    let response =
        S3Response::error_with_ids(&source, &contract.resource, &contract.context.wire_ids);
    finish_selected(
        &contract.authority(Stage::Execution),
        source,
        (identity, response),
        policy_for(&contract.context.wire_ids),
        None,
        None,
    )
}

pub(super) fn put_checksum_failed(rejection: &ChecksumRejection) -> DispatchedResponse {
    finish_selected(
        rejection.authority(),
        Arc::clone(rejection.source()),
        (
            Identity::PutChecksum(rejection.identity()),
            S3Response::put_checksum_error(rejection),
        ),
        policy_for(rejection.ids()),
        None,
        None,
    )
}

pub(super) fn put_acl_failed(rejection: &AclRejection) -> DispatchedResponse {
    finish_selected(
        rejection.authority(),
        Arc::clone(rejection.source()),
        (
            Identity::PutAcl(rejection.identity()),
            S3Response::put_acl_error(rejection),
        ),
        policy_for(rejection.ids()),
        None,
        None,
    )
}

pub(super) fn put_metadata_failed(rejection: &MetadataRejection) -> DispatchedResponse {
    finish_selected(
        rejection.authority(),
        Arc::clone(rejection.source()),
        (
            Identity::PutMetadata(rejection.identity()),
            S3Response::put_metadata_error(rejection),
        ),
        policy_for(rejection.ids()),
        None,
        None,
    )
}

pub(super) fn put_tags_failed(rejection: &TagRejection) -> DispatchedResponse {
    finish_selected(
        rejection.authority(),
        Arc::clone(rejection.source()),
        (
            Identity::PutTags(rejection.error().cause()),
            S3Response::put_tags_error(rejection),
        ),
        policy_for(rejection.ids()),
        None,
        None,
    )
}

pub(super) fn put_validation_failed(rejection: &PutRejection) -> DispatchedResponse {
    finish_selected(
        rejection.authority(),
        Arc::clone(rejection.source()),
        (
            Identity::PutValidation(rejection.kind()),
            S3Response::put_validation_error(rejection),
        ),
        policy_for(rejection.wire_ids()),
        None,
        None,
    )
}

pub(super) fn streaming_mode_rejected(
    failure: super::put::StreamingModeFailure,
) -> DispatchedResponse {
    let (put, rejection) = failure.into_parts();
    let contract = put.contract();
    let authority = contract.authority(Stage::Validation);
    let (identity, source, wire) = rejection.into_parts();
    let response = match wire {
        super::super::serve::ChunkedModeWire::Standard => {
            S3Response::error_with_ids(&source, &contract.resource, &contract.context.wire_ids)
        }
        super::super::serve::ChunkedModeWire::DeclaredTooLarge { proposed, max } => {
            S3Response::streaming_mode_too_large(proposed, max, &source, &contract.context.wire_ids)
        }
    };
    finish_selected(
        &authority,
        Arc::new(source),
        (Identity::StreamingMode(identity), response),
        policy_for(&contract.context.wire_ids),
        None,
        None,
    )
}

pub(super) fn decoded_body_shortfall(
    ctx: &crate::http::StreamingPutContext,
    evidence: crate::http::chunked::DecodedShortfall,
) -> DispatchedResponse {
    counted_put_incomplete_body(
        ctx,
        crate::http::response::CountedBodyEvidence::Decoded(evidence),
    )
}

pub(super) fn invalid_chunk_size(
    ctx: &crate::http::StreamingPutContext,
    evidence: crate::http::chunked::InvalidChunkSizeEvidence,
) -> DispatchedResponse {
    let authority = ctx.contract.authority(Stage::RequestBody);
    let ids = &ctx.contract.context.wire_ids;
    let source = evidence.into_source();
    let response = S3Response::error_with_ids(&source, &ctx.contract.resource, ids);
    finish_selected(
        &authority,
        Arc::new(source),
        (Identity::InvalidChunkSize, response),
        policy_for(ids),
        None,
        None,
    )
}

pub(super) fn malformed_chunked_body(
    ctx: &crate::http::StreamingPutContext,
    evidence: crate::http::chunked::MalformedChunkedBodyEvidence,
) -> DispatchedResponse {
    let authority = ctx.contract.authority(Stage::RequestBody);
    let ids = &ctx.contract.context.wire_ids;
    let source = evidence.into_source();
    let response = S3Response::malformed_chunked_body(&source, ids);
    finish_selected(
        &authority,
        Arc::new(source),
        (Identity::MalformedChunkedBody, response),
        policy_for(ids),
        None,
        None,
    )
}

pub(super) fn decoded_body_overrun(
    ctx: &crate::http::StreamingPutContext,
    evidence: crate::http::chunked::DecodedOverrun,
) -> DispatchedResponse {
    counted_put_incomplete_body(
        ctx,
        crate::http::response::CountedBodyEvidence::DecodedOverrun(evidence),
    )
}

pub(super) fn trailer_chunk_overrun(
    ctx: &crate::http::StreamingPutContext,
    evidence: crate::http::chunked::DecodedTrailerOverrun,
) -> DispatchedResponse {
    let authority = ctx.contract.authority(Stage::RequestBody);
    let ids = &ctx.contract.context.wire_ids;
    let source = ServerError::InvalidRequest {
        reason: crate::http::chunked::TRAILER_CHUNK_OVERRUN_MESSAGE.to_string(),
    };
    let response = S3Response::trailer_chunk_overrun(evidence, &source, ids);
    finish_selected(
        &authority,
        Arc::new(source),
        (Identity::TrailerChunkOverrun, response),
        policy_for(ids),
        None,
        None,
    )
}

pub(super) fn body_read_failed(
    ctx: &crate::http::StreamingPutContext,
    failure: crate::http::serve::BodyReadFailure,
) -> DispatchedResponse {
    let authority = ctx.contract.authority(Stage::RequestBody);
    let ids = &ctx.contract.context.wire_ids;
    let identity = Identity::BodyRead(failure.kind());
    let source = failure.into_source();
    let response = S3Response::error_with_ids(&source, &ctx.contract.resource, ids);
    finish_selected(
        &authority,
        Arc::new(source),
        (identity, response),
        policy_for(ids),
        None,
        None,
    )
}

pub(super) fn presigned_raw_incomplete_body(
    ctx: &crate::http::StreamingPutContext,
    evidence: crate::http::serve::PresignedRawBodyCounts,
) -> DispatchedResponse {
    counted_put_incomplete_body(
        ctx,
        crate::http::response::CountedBodyEvidence::PresignedRaw(evidence),
    )
}

pub(super) fn presigned_payload_hash_mismatch(
    ctx: &crate::http::StreamingPutContext,
    evidence: crate::http::serve::PresignedPayloadHashMismatch,
) -> DispatchedResponse {
    let authority = ctx.contract.authority(Stage::RequestBody);
    let ids = &ctx.contract.context.wire_ids;
    let source = evidence.into_source();
    let response = S3Response::error_with_ids(&source, &ctx.contract.resource, ids);
    finish_selected(
        &authority,
        Arc::new(source),
        (Identity::PresignedPayloadHashMismatch, response),
        policy_for(ids),
        None,
        None,
    )
}

fn counted_put_incomplete_body(
    ctx: &crate::http::StreamingPutContext,
    evidence: crate::http::response::CountedBodyEvidence,
) -> DispatchedResponse {
    let identity = match &evidence {
        crate::http::response::CountedBodyEvidence::Decoded(_) => Identity::DecodedBodyShortfall,
        crate::http::response::CountedBodyEvidence::DecodedOverrun(_) => {
            Identity::DecodedBodyOverrun
        }
        crate::http::response::CountedBodyEvidence::PresignedRaw(_) => {
            Identity::PresignedRawIncompleteBody
        }
    };
    let authority = ctx.contract.authority(Stage::RequestBody);
    let ids = &ctx.contract.context.wire_ids;
    finish_selected(
        &authority,
        Arc::new(ServerError::IncompleteBody),
        (identity, S3Response::counted_incomplete_body(evidence, ids)),
        policy_for(ids),
        None,
        None,
    )
}

pub(super) fn get_validation_failed(
    failure: super::buffered::GetValidationFailure,
) -> DispatchedResponse {
    use super::buffered::GetValidationError;
    let (contract, error) = failure.into_parts();
    let (identity, source) = match error {
        GetValidationError::Selection(error) => {
            let identity = Identity::GetSelection(error.kind());
            let (source, response) =
                S3Response::get_selection_error(error, &contract.context.wire_ids);
            return finish_selected(
                &contract.authority(Stage::Validation),
                Arc::new(source),
                (identity, response),
                policy_for(&contract.context.wire_ids),
                None,
                None,
            );
        }
        GetValidationError::Customer(error) => {
            let rejection = error.reject_get();
            let response =
                S3Response::encryption_header_error(&rejection, &contract.context.wire_ids);
            return finish_selected(
                &contract.authority(Stage::Validation),
                Arc::clone(rejection.source()),
                (Identity::GetCustomerHeader(rejection.identity()), response),
                policy_for(&contract.context.wire_ids),
                None,
                None,
            );
        }
        GetValidationError::Encryption(header) => (
            Identity::GetEncryptionHeader,
            ServerError::InvalidManagedEncryptionReadHeader { header },
        ),
        GetValidationError::VersionId(error) => (Identity::GetVersionId, error.into()),
    };
    let response =
        S3Response::error_with_ids(&source, &contract.resource, &contract.context.wire_ids);
    finish_selected(
        &contract.authority(Stage::Validation),
        Arc::new(source),
        (identity, response),
        policy_for(&contract.context.wire_ids),
        None,
        None,
    )
}

fn render_with_policy(
    authority: &Authority,
    source: Arc<ServerError>,
    policy: InvariantPolicy,
    admission_failure: Option<super::AdmissionFailure>,
    request_worker: Option<Arc<tokio::task::JoinError>>,
) -> DispatchedResponse {
    let selected = select_response(authority, &source).unwrap_or_else(|| {
        let identity = invariant(authority, &source, policy, "disallowed_identity");
        let response = S3Response::error_with_ids(
            &ServerError::InternalError {
                reason: "disallowed stage-bound S3 error".to_string(),
            },
            &authority.contract.resource,
            &authority.contract.context.wire_ids,
        );
        (identity, response)
    });
    finish_selected(
        authority,
        source,
        selected,
        policy,
        admission_failure,
        request_worker,
    )
}

fn finish_selected(
    authority: &Authority,
    source: Arc<ServerError>,
    (mut identity, mut response): (Identity, S3Response),
    policy: InvariantPolicy,
    admission_failure: Option<super::AdmissionFailure>,
    request_worker: Option<Arc<tokio::task::JoinError>>,
) -> DispatchedResponse {
    let wire_ids = &authority.contract.context.wire_ids;
    // XML serialization has already completed. Do not introduce a fallible
    // read worker merely to obtain chunked framing for these known bytes.
    if identity != Identity::NotModified {
        match response
            .stream
            .as_mut()
            .map(|stream| stream.take_buffered_bytes())
        {
            Some(Some(bytes)) => {
                response.body = bytes;
                response.stream = None;
            }
            Some(None) => {
                identity = invariant(authority, &source, policy, "fallible_xml_document");
                let (body, diagnostic) = super::conversion_error_document(wire_ids);
                response.status_code = 500;
                response.headers =
                    vec![("Content-Type".to_string(), "application/xml".to_string())];
                response.body = body;
                response.stream = None;
                response.error_diagnostic = Some(diagnostic);
                response.include_wire_ids = true;
            }
            None => {}
        }
    }
    let mut diagnostic = response.error_diagnostic.clone().unwrap_or_else(|| {
        super::super::response::ErrorDiagnostic {
            status_code: response.status_code,
            error_code: source.s3_error_code(),
            cause_label: source.diagnostic_cause_label(),
            cause_chain: source.diagnostic_cause_chain(),
        }
    });
    diagnostic.cause_label = source.diagnostic_cause_label();
    diagnostic.cause_chain = if identity == Identity::InvariantInternal {
        format!(
            "error_contract_invariant>{}",
            source.diagnostic_cause_chain()
        )
    } else {
        source.diagnostic_cause_chain()
    };
    if let Some(failure) = admission_failure.as_ref() {
        diagnostic.cause_label = "request_admission_exhausted";
        diagnostic.cause_chain = format!("request_admission>{}", failure.label());
    }
    if let Some(failure) = request_worker.as_ref() {
        diagnostic.cause_label = "request_worker_failed";
        diagnostic.cause_chain = if failure.is_panic() {
            "request_worker>panic"
        } else {
            "request_worker>cancelled"
        }
        .to_string();
    }
    if response.error_diagnostic.is_some() {
        response.error_diagnostic = Some(diagnostic.clone());
    }
    let mapped = Arc::new(MappedFailure {
        contract: Arc::clone(&authority.contract),
        source,
        _worker_panic: None,
        _conversion: None,
        _admission_failure: admission_failure,
        _request_worker: request_worker,
        #[cfg(test)]
        _release: super::testing::take_mapped_release(wire_ids.host_id()),
        stage: authority.stage,
        identity,
        channel: if identity == Identity::NotModified {
            Channel::EmptyNotModified
        } else if identity == Identity::Routing(crate::http::router::S3RouteIdentity::NullTarget) {
            Channel::EmptyRouting
        } else {
            Channel::OrdinaryXml
        },
        diagnostic,
    });
    #[cfg(test)]
    super::testing::mapped_created(wire_ids.host_id(), mapped.test_observation());
    mapped.observe("selected");
    DispatchedResponse::mapped(response, mapped)
}
