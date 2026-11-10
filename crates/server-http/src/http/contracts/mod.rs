// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Dispatcher-selected contracts for the first integrated runtime paths.
//!
//! Stage capabilities and mapped failures are deliberately private. Parsing a
//! request, accepting its body, executing storage work and committing an outgoing
//! response are separate transitions; the renderer cannot invent their history.

use std::sync::Arc;

use super::operation::{EffectiveRequestKind, SmithyOperationKind};
use super::response::{S3Response, WireResponseIds};
use super::router::S3Operation;
use super::{HttpFrontend, S3Request};
use crate::error::ServerError;
use server_core::error::ExecutionCause;

mod buffered;
mod execution;
mod mapped;
#[cfg(test)]
#[path = "tests/permissions.rs"]
mod permission_tests;
mod streaming;
#[cfg(test)]
mod structure_tests;
#[cfg(test)]
pub(super) mod testing;
pub(super) use mapped::{ConversionFailure, MappedFailure};
pub(super) mod transport;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BodyMode {
    Buffered,
    Streaming,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Profile {
    Protocol,
    Put { conditional: bool, body: BodyMode },
    Get { conditional: bool },
}

#[derive(Debug)]
enum ConditionalRequest {
    Read {
        bucket: String,
        key: String,
        version: Option<s3_types::VersionId>,
        condition: server_core::conditional::ReadCondition,
    },
    Write {
        bucket: String,
        key: String,
        condition: server_core::conditional::WriteCondition,
    },
}

/// Retained by the request, worker and outgoing response. Fields are not caller
/// supplied; selection consumes the actual route discriminator and headers.
#[derive(Debug)]
pub(super) struct Contract {
    profile: Profile,
    resource: String,
    conditional_execution: server_core::conditional::ConditionalExecution,
    conditional_request: Option<ConditionalRequest>,
    first_read: std::sync::Mutex<ReadStart>,
    _http_admission: Option<super::HttpRequestAdmission>,
}

/// Dispatcher-written receipt. The outer worker owner can retain the actual
/// selected contract after unwinding, but cannot select an operation from a panic.
#[derive(Debug, Default)]
pub(super) struct DispatchReceipt(std::sync::OnceLock<Arc<Contract>>);
impl DispatchReceipt {
    pub(super) fn selected(&self, contract: &Arc<Contract>) {
        assert!(
            self.0.set(Arc::clone(contract)).is_ok(),
            "request dispatched twice"
        );
    }
    pub(super) fn worker_failed(
        &self,
        failure: tokio::task::JoinError,
        ids: &WireResponseIds,
    ) -> S3Response {
        let contract = self.0.get().cloned().unwrap_or_else(Contract::protocol);
        worker_failed(&contract, failure, ids)
    }
}

#[derive(Debug)]
enum ReadStart {
    Unprimed,
    Ready(FirstRead),
    Taken,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Authentication,
    Admission,
    Routing,
    RequestParsing,
    Validation,
    Execution,
    RequestBody,
    Worker,
    OutgoingPreflight,
    CommittedBody,
    ResponseConversion,
}

struct Authority {
    contract: Arc<Contract>,
    stage: Stage,
}

pub(super) struct Failure {
    authority: Authority,
    error: Arc<ServerError>,
}

// This conversion is local to the validation/execution dispatcher below, not
// available to request helpers as a caller-selected stage annotation.
enum DispatchFailure {
    Validation(ServerError),
    Execution(ServerError),
}

impl From<ServerError> for DispatchFailure {
    fn from(error: ServerError) -> Self {
        Self::Validation(error)
    }
}

impl Contract {
    fn protocol() -> Arc<Self> {
        Self::protocol_context("", None)
    }
    fn protocol_context(
        resource: &str,
        admission: Option<super::HttpRequestAdmission>,
    ) -> Arc<Self> {
        Arc::new(Self {
            profile: Profile::Protocol,
            resource: resource.to_string(),
            conditional_execution: server_core::conditional::ConditionalExecution::new(),
            conditional_request: None,
            first_read: std::sync::Mutex::new(ReadStart::Unprimed),
            _http_admission: admission,
        })
    }
    pub(super) fn selected(
        operation: &S3Operation,
        req: &S3Request,
        streaming: bool,
    ) -> Option<Arc<Self>> {
        let conditional = req.header("if-match").is_some() || req.header("if-none-match").is_some();
        let profile = match operation.effective_request_kind(&req.headers) {
            EffectiveRequestKind::Smithy(SmithyOperationKind::PutObject) => Profile::Put {
                conditional,
                body: if streaming {
                    BodyMode::Streaming
                } else {
                    BodyMode::Buffered
                },
            },
            EffectiveRequestKind::Smithy(SmithyOperationKind::GetObject) => Profile::Get {
                conditional: conditional
                    || req.header("if-modified-since").is_some()
                    || req.header("if-unmodified-since").is_some(),
            },
            _ => return None,
        };
        let conditional_request = match operation {
            S3Operation::PutObject { bucket, key } => super::write_condition_from_headers(req)
                .ok()
                .map(|condition| ConditionalRequest::Write {
                    bucket: bucket.to_string(),
                    key: key.clone(),
                    condition,
                }),
            S3Operation::GetObject { bucket, key } => Some(ConditionalRequest::Read {
                bucket: bucket.to_string(),
                key: key.clone(),
                version: super::parse_version_id(req).ok().flatten(),
                condition: super::read_condition_from_headers(req),
            }),
            _ => None,
        };
        Some(Arc::new(Self {
            profile,
            resource: req.path().to_string(),
            conditional_execution: server_core::conditional::ConditionalExecution::new(),
            conditional_request,
            first_read: std::sync::Mutex::new(ReadStart::Unprimed),
            _http_admission: req.http_admission.clone(),
        }))
    }

    pub(super) fn has_outgoing_body(&self, status: u16) -> bool {
        matches!(self.profile, Profile::Get { .. }) && matches!(status, 200 | 206)
    }

    pub(super) fn take_first_read(&self) -> Result<FirstRead, &'static str> {
        let mut state = self.first_read.lock().unwrap_or_else(|p| p.into_inner());
        match std::mem::replace(&mut *state, ReadStart::Taken) {
            ReadStart::Ready(first) => Ok(first),
            ReadStart::Unprimed | ReadStart::Taken => {
                Err("GetObject stream was not primed exactly once before response handoff")
            }
        }
    }

    fn authority(self: &Arc<Self>, stage: Stage) -> Authority {
        Authority {
            contract: Arc::clone(self),
            stage,
        }
    }

    fn matches_evaluation(
        &self,
        evaluation: &server_core::conditional::ConditionalEvaluation,
    ) -> bool {
        evaluation.matches_execution(&self.conditional_execution)
            && match self.conditional_request.as_ref() {
                Some(ConditionalRequest::Read {
                    bucket,
                    key,
                    version,
                    condition,
                }) => {
                    evaluation.matches_subject(bucket, key, *version)
                        && evaluation.matches_read(condition)
                }
                Some(ConditionalRequest::Write {
                    bucket,
                    key,
                    condition,
                }) => {
                    evaluation.matches_subject(bucket, key, None)
                        && evaluation.matches_write(condition)
                }
                None => false,
            }
    }

    fn permits(&self, stage: Stage, error: &ServerError) -> bool {
        use ServerError as E;
        if self.profile == Profile::Protocol {
            return match stage {
                Stage::Admission => matches!(error, E::SlowDown),
                Stage::Worker => matches!(error, E::InternalError { .. }),
                Stage::Routing => matches!(
                    error,
                    E::InvalidBucketName { .. }
                        | E::InvalidURI { .. }
                        | E::KeyTooLongError { .. }
                        | E::InvalidRequest { .. }
                        | E::MethodNotAllowed
                        | E::PutMultipartUploadMethodNotAllowed
                ),
                Stage::RequestParsing => matches!(error, E::InvalidRequest { .. }),
                Stage::RequestBody => matches!(
                    error,
                    E::InvalidRequest { .. } | E::MaxMessageLengthExceeded { .. }
                ),
                _ => false,
            };
        }
        if stage == Stage::RequestBody
            && !matches!(
                self.profile,
                Profile::Put {
                    body: BodyMode::Streaming,
                    ..
                }
            )
        {
            return false;
        }
        if stage == Stage::OutgoingPreflight && !matches!(self.profile, Profile::Get { .. }) {
            return false;
        }
        match error {
            E::Execution(failure) => match failure.cause() {
                ExecutionCause::ConditionalConflict => {
                    stage == Stage::Execution
                        && matches!(
                            self.profile,
                            Profile::Put {
                                conditional: true,
                                ..
                            }
                        )
                        && failure.publication_knowledge()
                            == storage::PutPublicationKnowledge::PublicationExcluded
                        && match self.conditional_request.as_ref() {
                            Some(ConditionalRequest::Write {
                                bucket,
                                key,
                                condition,
                            }) => failure.matches_write_execution(
                                &self.conditional_execution,
                                bucket,
                                key,
                                condition,
                            ),
                            _ => false,
                        }
                }
                ExecutionCause::Pressure => matches!(
                    stage,
                    Stage::Admission
                        | Stage::Execution
                        | Stage::RequestBody
                        | Stage::OutgoingPreflight
                ),
                ExecutionCause::OutcomeUnconfirmed
                | ExecutionCause::RecoveryPending
                | ExecutionCause::InternalFailure => true,
            },
            // Legacy cause-sensitive construction is never authority on these
            // migrated execution paths. A condition header cannot grant it.
            E::ConditionalRequestConflict { .. } | E::OperationAborted => false,
            E::SlowDown => self.profile == Profile::Protocol && stage == Stage::Admission,
            E::PreconditionFailed { .. } | E::NotModified { .. } => false,
            E::EvaluatedCondition(evaluation) => {
                stage == Stage::Execution && self.matches_evaluation(evaluation)
            }
            E::ObjectNotFound { .. }
            | E::VersionNotFound { .. }
            | E::DeleteMarkerHit { .. }
            | E::InvalidRange { .. }
            | E::InvalidPartNumber { .. } => {
                stage == Stage::Execution && matches!(self.profile, Profile::Get { .. })
            }
            E::InvalidChunkSize { .. } => {
                stage == Stage::RequestBody
                    && matches!(
                        self.profile,
                        Profile::Put {
                            body: BodyMode::Streaming,
                            ..
                        }
                    )
            }
            E::Auth(auth::AuthError::SignatureMismatch { .. }) => {
                // Both header verification and chunk/trailer verification
                // retain replay diagnostics. Their actual owners, not the
                // presence of diagnostics, distinguish these stages.
                matches!(stage, Stage::Authentication | Stage::RequestBody)
            }
            E::Auth(_) => stage == Stage::Authentication,
            E::WrongRegion { .. } => matches!(stage, Stage::Authentication | Stage::Admission),
            E::AccessDenied | E::BucketNotFound { .. } => {
                matches!(stage, Stage::Execution | Stage::Admission)
            }
            // Write authorization runs inside coordinator execution for both
            // buffered PUT and streaming preparation, never route admission.
            E::SseCBlockedAccessDenied { .. } | E::AccessControlListNotSupported => {
                stage == Stage::Execution && matches!(self.profile, Profile::Put { .. })
            }
            // Retention updates and protected deletes are separate operations;
            // neither ordinary PUT nor GET produces this specialized denial.
            E::ObjectLockProtectedAccessDenied => false,
            // Only buffered authentication verifies the complete payload;
            // streaming PUT verifies it incrementally at RequestBody.
            E::XAmzContentSHA256Mismatch { .. } => {
                (stage == Stage::Authentication
                    && !matches!(
                        self.profile,
                        Profile::Put {
                            body: BodyMode::Streaming,
                            ..
                        }
                    ))
                    || (stage == Stage::RequestBody
                        && matches!(
                            self.profile,
                            Profile::Put {
                                body: BodyMode::Streaming,
                                ..
                            }
                        ))
            }
            E::InvalidRequest { .. } => matches!(
                stage,
                Stage::Authentication | Stage::Validation | Stage::Execution | Stage::RequestBody
            ),
            // SSE-C parsing is common to reads and writes. Execution uses
            // InvalidRequest for stored/request encryption incompatibilities,
            // not these request-header parser errors.
            E::InvalidSseCustomerKeyMd5
            | E::MissingSseCustomerAlgorithm
            | E::MissingSseCustomerKey
            | E::MissingSseCustomerKeyMd5
            | E::InvalidEncryptionAlgorithmError { .. }
            | E::InvalidDigest => stage == Stage::Validation,
            E::InvalidArgument { .. } => {
                stage == Stage::Validation
                    || (stage == Stage::Execution && matches!(self.profile, Profile::Put { .. }))
            }
            E::InvalidManagedEncryptionReadHeader { .. } | E::InvalidVersionId { .. } => {
                stage == Stage::Validation && matches!(self.profile, Profile::Get { .. })
            }
            // reject_streaming_fallthrough also runs on buffered GET: these
            // describe unsupported streaming input, not write metadata.
            E::MissingContentLength | E::UnsupportedStreamingToken { .. } => {
                stage == Stage::Validation
            }
            E::InvalidRequestHostId { .. }
            | E::DuplicateChecksumHeader { .. }
            | E::InvalidRedirectLocation { .. }
            | E::InvalidTag { .. }
            | E::InvalidTaggingHeader { .. }
            | E::MetadataTooLargeDetailed { .. }
            | E::RequestHeaderSectionTooLarge
            | E::HeaderNotImplemented { .. }
            | E::QueryParameterNotImplemented { .. } => {
                stage == Stage::Validation && matches!(self.profile, Profile::Put { .. })
            }
            // Managed/SSE-C write encryption setup also runs inside the
            // coordinator for both PUT body modes.
            E::NotImplemented { .. } => {
                matches!(self.profile, Profile::Put { .. })
                    && matches!(stage, Stage::Validation | Stage::Execution)
            }
            E::ContentMd5Mismatch | E::ChecksumDigestMismatch { .. } => {
                matches!(
                    self.profile,
                    Profile::Put {
                        body: BodyMode::Buffered,
                        ..
                    }
                ) && stage == Stage::Validation
                    || matches!(
                        self.profile,
                        Profile::Put {
                            body: BodyMode::Streaming,
                            ..
                        }
                    ) && stage == Stage::RequestBody
            }
            E::ObjectTooLarge { .. } => {
                matches!(
                    self.profile,
                    Profile::Put {
                        body: BodyMode::Streaming,
                        ..
                    }
                ) && matches!(stage, Stage::Validation | Stage::RequestBody)
            }
            E::MalformedChunkedBody { .. }
            | E::IncompleteBody
            | E::PresignedStreamingIncompleteBody { .. }
            | E::PresignedStreamingContentSHA256Mismatch { .. }
            | E::MalformedTrailerError { .. } => {
                stage == Stage::RequestBody
                    && matches!(
                        self.profile,
                        Profile::Put {
                            body: BodyMode::Streaming,
                            ..
                        }
                    )
            }
            // Legacy aliases have no producer on these scoped paths.
            E::InvalidArgumentValue { .. } | E::MetadataTooLarge | E::BadDigest => false,
            E::Store(_)
            | E::BucketSnapshotLoad(_)
            | E::ObjectRead(_)
            | E::StreamUpload(_)
            | E::DirectPut(_)
            | E::Ec(_)
            | E::MetadataBlobError { .. }
            | E::InternalError { .. }
            | E::IntegrityError { .. }
            | E::IdentityProvider(_) => true,
            _ => false,
        }
    }
}

impl Authority {
    fn failure(self, error: ServerError) -> Failure {
        Failure {
            authority: self,
            error: Arc::new(error),
        }
    }
}

impl Failure {
    pub(super) fn error(&self) -> &ServerError {
        &self.error
    }

    #[cfg(test)]
    pub(super) fn into_error(self) -> ServerError {
        Arc::try_unwrap(self.error).expect("unrendered failure has a unique source")
    }

    pub(super) fn render(&self, wire_ids: &WireResponseIds) -> S3Response {
        mapped::render(&self.authority, Arc::clone(&self.error), wire_ids)
    }
}

pub(super) fn legacy_execution_error(
    failure: &server_core::error::ExecutionFailure,
    resource: &str,
    wire_ids: &WireResponseIds,
) -> S3Response {
    execution::render_legacy(failure, resource, wire_ids)
}

pub(super) fn legacy_execution_message(failure: &server_core::error::ExecutionFailure) -> String {
    execution::legacy_message(failure)
}

/// Conversion failures use a complete in-memory error document even when a
/// response cannot be represented as valid Hyper headers.
pub(super) fn conversion_error_document(
    wire_ids: &WireResponseIds,
) -> (Vec<u8>, super::response::ErrorDiagnostic) {
    let body = super::xml::error_xml(
        "InternalError",
        "We encountered an internal error. Please try again.",
        "",
        wire_ids.request_id(),
    )
    .into_bytes();
    let diagnostic = super::response::ErrorDiagnostic {
        status_code: 500,
        error_code: "InternalError",
        cause_label: "internal_error",
        cause_chain: "server_error>internal_error".to_string(),
    };
    (body, diagnostic)
}

pub(super) fn conversion_failed(
    response: S3Response,
    error: ConversionFailure,
    wire_ids: &WireResponseIds,
) -> S3Response {
    mapped::conversion_failed(response, error, wire_ids)
}

/// Admission precedes operation classification. This concrete transition mints
/// a protocol context, never an invented PutObject profile or a caller-selected
/// allowed set. Both a full queue and closed admission reject new work.
#[derive(Debug)]
pub(super) enum AdmissionFailure {
    Closed(tokio::sync::AcquireError),
    WaitBudget(tokio::time::error::Elapsed),
}
impl AdmissionFailure {
    fn label(&self) -> &'static str {
        match self {
            Self::Closed(_) => "admission_closed",
            Self::WaitBudget(_) => "admission_wait_budget_exhausted",
        }
    }
}

impl std::fmt::Display for AdmissionFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.label())
    }
}
impl std::error::Error for AdmissionFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Closed(source) => Some(source),
            Self::WaitBudget(source) => Some(source),
        }
    }
}

pub(super) fn admission_rejected(
    failure: AdmissionFailure,
    wire_ids: &WireResponseIds,
) -> S3Response {
    mapped::admission_failed(
        &Contract::protocol().authority(Stage::Admission),
        failure,
        wire_ids,
    )
}

/// First read completed before handing headers to Hyper. Construction is owned
/// by `prime`, which runs in the blocking response-construction worker.
#[derive(Debug)]
pub(super) struct FirstRead {
    chunk: Option<crate::coordinator::ReadChunk>,
    complete: bool,
}

impl FirstRead {
    pub(super) fn empty_complete(&self) -> bool {
        self.complete
            && self
                .chunk
                .as_ref()
                .is_none_or(|chunk| chunk.as_ref().is_empty())
    }

    pub(super) fn into_outcome(self) -> (Option<crate::coordinator::ReadChunk>, bool) {
        (self.chunk, self.complete)
    }
}

pub(super) fn prime(
    mut response: S3Response,
    chunk_size: usize,
    wire_ids: &WireResponseIds,
) -> S3Response {
    if let Some(contract) = response.contract.as_ref() {
        if contract.has_outgoing_body(response.status_code) {
            if let Some(stream) = response.stream.as_mut() {
                let first = stream.next_chunk(chunk_size).and_then(|first| {
                    if !stream.is_complete()
                        && first.as_ref().is_none_or(|chunk| chunk.as_ref().is_empty())
                    {
                        Err(ServerError::InternalError {
                            reason: "outgoing preflight made no progress without verified EOF"
                                .to_string(),
                        })
                    } else {
                        Ok(first)
                    }
                });
                match first {
                    Ok(first) => {
                        let mut state = contract
                            .first_read
                            .lock()
                            .unwrap_or_else(|p| p.into_inner());
                        assert!(
                            matches!(*state, ReadStart::Unprimed),
                            "GetObject preflight repeated"
                        );
                        *state = ReadStart::Ready(FirstRead {
                            chunk: first,
                            complete: stream.is_complete(),
                        });
                    }
                    Err(error) => {
                        let mut failure = contract
                            .authority(Stage::OutgoingPreflight)
                            .failure(error)
                            .render(wire_ids);
                        // These values were selected through the request's admitted
                        // CORS lookup. Preserve only that enrichment, not successful
                        // object/framing headers, and never start a new lookup here.
                        failure
                            .headers
                            .extend(response.headers.into_iter().filter(|(name, _)| {
                                name.to_ascii_lowercase().starts_with("access-control-")
                                    || name.eq_ignore_ascii_case("vary")
                            }));
                        return failure;
                    }
                }
            }
        }
    }
    response
}

pub(super) fn observe_transport(
    contract: Option<&Arc<Contract>>,
    status: u16,
    committed: bool,
    completed: bool,
    source_complete: bool,
    suppressed_head: bool,
) {
    let _ = observability::event(
        super::TRACE_TARGET,
        "response_transport_terminated",
        Some(format_args!(
            "profile={:?} status={} committed={} delivery_completed={} source_complete={} suppressed_head={}",
            contract.map(|contract| &contract.profile),
            status,
            committed,
            completed,
            source_complete,
            suppressed_head,
        )),
    );
    if completed && !source_complete && !suppressed_head {
        let _ = observability::event(
            super::TRACE_TARGET,
            "error_contract_invariant",
            Some(format_args!(
                "reason=transport_finished_without_source_terminal status={status}"
            )),
        );
    }
}

pub(super) fn abort_response(
    signal: &transport::CommitSignal,
    failure: super::ReadWorkerFailure,
    status: u16,
    wire_ids: WireResponseIds,
) -> Arc<MappedFailure> {
    let mapped = mapped::aborted(signal, failure, status, wire_ids);
    let diagnostic = mapped.diagnostic();
    let contract = &signal.contract;
    let _ = observability::event(
        super::TRACE_TARGET,
        "committed_response_abort",
        Some(format_args!(
            "profile={:?} stage={:?} committed={} cause_label={} cause_chain={}",
            contract.profile,
            Stage::CommittedBody,
            signal.committed(),
            diagnostic.cause_label,
            diagnostic.cause_chain
        )),
    );
    mapped
}

pub(super) fn prepare_streaming(
    frontend: &HttpFrontend,
    req: &S3Request,
    bucket: &str,
    key: &str,
    uses_aws_chunked_transport: bool,
    contract: Arc<Contract>,
) -> Result<super::StreamingPutContext, Failure> {
    streaming::prepare(
        frontend,
        req,
        bucket,
        key,
        uses_aws_chunked_transport,
        contract,
    )
}

pub(super) fn execute<T>(
    ctx: &super::StreamingPutContext,
    action: impl FnOnce() -> Result<T, ServerError>,
) -> Result<T, Failure> {
    action().map_err(|error| ctx.contract.authority(Stage::Execution).failure(error))
}

fn protocol_rejected(
    error: ServerError,
    resource: &str,
    admission: Option<super::HttpRequestAdmission>,
    stage: Stage,
    ids: &WireResponseIds,
) -> S3Response {
    Contract::protocol_context(resource, admission)
        .authority(stage)
        .failure(error)
        .render(ids)
}
pub(super) fn routing_rejected(
    error: ServerError,
    resource: &str,
    admission: Option<super::HttpRequestAdmission>,
    ids: &WireResponseIds,
) -> S3Response {
    protocol_rejected(error, resource, admission, Stage::Routing, ids)
}
pub(super) fn parsing_rejected(
    error: ServerError,
    admission: Option<super::HttpRequestAdmission>,
    ids: &WireResponseIds,
) -> S3Response {
    protocol_rejected(error, "", admission, Stage::RequestParsing, ids)
}
pub(super) fn body_collection_rejected(
    error: ServerError,
    admission: Option<super::HttpRequestAdmission>,
    ids: &WireResponseIds,
) -> S3Response {
    protocol_rejected(error, "", admission, Stage::RequestBody, ids)
}

pub(super) fn worker_failed(
    contract: &Arc<Contract>,
    failure: tokio::task::JoinError,
    wire_ids: &WireResponseIds,
) -> S3Response {
    mapped::worker_failed(contract, failure, wire_ids)
}

pub(super) fn body_error(
    ctx: &super::StreamingPutContext,
    error: ServerError,
    wire_ids: &WireResponseIds,
) -> S3Response {
    ctx.contract
        .authority(Stage::RequestBody)
        .failure(error)
        .render(wire_ids)
}

pub(super) fn validation_error(
    contract: &Arc<Contract>,
    error: ServerError,
    wire_ids: &WireResponseIds,
) -> S3Response {
    contract
        .authority(Stage::Validation)
        .failure(error)
        .render(wire_ids)
}

pub(super) fn handle_buffered(
    frontend: &HttpFrontend,
    req: &S3Request,
    operation: S3Operation,
    contract: Arc<Contract>,
    wire_ids: &WireResponseIds,
) -> S3Response {
    buffered::handle(frontend, req, operation, contract, wire_ids)
}
