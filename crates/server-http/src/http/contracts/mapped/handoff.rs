// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! The only place a dispatched response is opened for HTTP conversion.

use super::super::buffered::Overrides;
use super::{Contract, FirstRead, MappedFailure, ReadStart, Stage};
use crate::http::*;

/// Both wire IDs and transport diagnostics follow this one immutable allocation.
#[derive(Clone, Debug)]
pub(in crate::http) struct ResponseTraceMeta(Arc<RequestMetadata>);

impl std::ops::Deref for ResponseTraceMeta {
    type Target = RequestMetadata;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[derive(Debug)]
pub(in crate::http) struct RequestMetadata {
    pub(in crate::http) context: observability::TraceContext,
    pub(in crate::http) wire_ids: WireResponseIds,
    pub(in crate::http) method: String,
    pub(in crate::http) path: String,
    pub(in crate::http) query: observability::QuerySummary,
    pub(in crate::http) started_at: Instant,
}

impl ResponseTraceMeta {
    #[must_use]
    pub fn new(
        context: observability::TraceContext,
        host_id: Arc<str>,
        method: impl Into<String>,
        path: impl Into<String>,
        query: impl Into<String>,
    ) -> Self {
        let query = query.into();
        Self(Arc::new(RequestMetadata {
            wire_ids: WireResponseIds::new(context.request_id(), host_id),
            context,
            method: method.into(),
            path: path.into(),
            query: observability::query_summary(&query),
            started_at: Instant::now(),
        }))
    }
}

/// Clone the whole owner for blocking work and transport, so a mapped error
/// can never outlive its request context or acquire a different contract.
#[derive(Clone)]
pub(in crate::http) enum ResponseOwner {
    Legacy(ResponseTraceMeta),
    Success(Arc<Contract>),
    Failure(Arc<MappedFailure>),
}

impl ResponseOwner {
    pub(in crate::http) fn meta(&self) -> &ResponseTraceMeta {
        match self {
            Self::Legacy(context) => context,
            Self::Success(contract) => &contract.context,
            Self::Failure(failure) => &failure.contract.context,
        }
    }

    pub(in crate::http) fn contract(&self) -> Option<&Arc<Contract>> {
        match self {
            Self::Legacy(_) => None,
            Self::Success(contract) => Some(contract),
            Self::Failure(failure) => Some(&failure.contract),
        }
    }

    pub(in crate::http) fn mapped_failure(&self) -> Option<&Arc<MappedFailure>> {
        match self {
            Self::Failure(failure) => Some(failure),
            _ => None,
        }
    }
}

/// The selected response and its original request travel together. Conversion
/// takes ownership and has no separate input for trace or contract selection.
///
/// ```compile_fail,E0616
/// use server_http::http::DispatchedResponse;
/// fn swap_contract(left: &mut DispatchedResponse, right: DispatchedResponse) {
///     left.owner = right.owner;
/// }
/// ```
///
/// ```compile_fail,E0616
/// use server_http::http::DispatchedResponse;
/// fn change_document(response: &mut DispatchedResponse) {
///     response.raw.body.clear();
/// }
/// ```
pub struct DispatchedResponse {
    raw: S3Response,
    owner: ResponseOwner,
    cors: crate::cors::ActualCorsHeaders,
    close: bool,
    overrides: Overrides,
}

impl DispatchedResponse {
    #[must_use]
    pub fn status_code(&self) -> u16 {
        self.raw.status_code
    }

    fn new(raw: S3Response, owner: ResponseOwner) -> Self {
        Self {
            raw,
            owner,
            cors: Default::default(),
            close: false,
            overrides: Overrides::default(),
        }
    }

    pub(in crate::http) fn legacy(raw: S3Response, context: &ResponseTraceMeta) -> Self {
        Self::new(raw, ResponseOwner::Legacy(context.clone()))
    }

    pub(in crate::http::contracts) fn success(raw: S3Response, contract: Arc<Contract>) -> Self {
        Self::new(raw, ResponseOwner::Success(contract))
    }

    pub(in crate::http::contracts) fn get_success(
        raw: S3Response,
        contract: Arc<Contract>,
        overrides: Overrides,
    ) -> Self {
        Self {
            overrides,
            ..Self::success(raw, contract)
        }
    }

    pub(super) fn mapped(raw: S3Response, failure: Arc<MappedFailure>) -> Self {
        Self::new(raw, ResponseOwner::Failure(failure))
    }

    pub(in crate::http) fn owner(&self) -> &ResponseOwner {
        &self.owner
    }

    pub(in crate::http) fn add_cors(&mut self, headers: crate::cors::ActualCorsHeaders) {
        self.cors = headers;
    }

    pub(in crate::http) fn close_connection(&mut self) {
        self.close = true;
    }
}

impl S3Response {
    pub(in crate::http) fn close_connection(&mut self) {
        // Bounded rejection and unread-body handoff may both require closure.
        if !self.headers.iter().any(|(name, value)| {
            name.eq_ignore_ascii_case("connection") && value.eq_ignore_ascii_case("close")
        }) {
            self.headers.push(("Connection".into(), "close".into()));
        }
    }
}

pub(in crate::http) fn prime(
    mut response: DispatchedResponse,
    chunk_size: usize,
) -> DispatchedResponse {
    if let ResponseOwner::Success(contract) = &response.owner {
        if contract.has_outgoing_body(response.raw.status_code) {
            if let Some(stream) = response.raw.stream.as_mut() {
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
                            .render();
                        failure.cors = response.cors;
                        failure.close = response.close;
                        return failure;
                    }
                }
            }
        }
    }
    response
}

/// Convert a `DispatchedResponse` into a hyper-compatible HTTP response.
#[must_use]
pub(in crate::http) fn s3_response_to_hyper(
    mut dispatched: DispatchedResponse,
    admission: Option<HttpRequestAdmission>,
    stream_read_chunk_size: usize,
    failure_diagnostics: ResponseFailureDiagnostics,
) -> http::Response<S3HyperBody> {
    #[cfg(any(test, debug_assertions))]
    fn fail_on_500_diagnostic(message: String, diagnostics: ResponseFailureDiagnostics) {
        if diagnostics.abort_on_500 {
            use std::io::Write as _;

            static ABORT_DIAGNOSTIC_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
            let _guard = ABORT_DIAGNOSTIC_LOCK
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mut stderr = std::io::stderr().lock();
            let _ = writeln!(stderr, "{message}");
            let _ = stderr.flush();
            drop(stderr);
            if should_dump_panic_on_500_flight_recorder() {
                observability::dump_flight_recorder_to_stderr("abort-on-500");
            }
            std::process::abort();
        }
        if diagnostics.panic_on_500 {
            if should_dump_panic_on_500_flight_recorder() {
                observability::dump_flight_recorder_to_stderr("panic-on-500");
            }
            panic!("{message}");
        }
    }

    fn internal_error_response(
        error: contracts::ConversionFailure,
        admission: Option<HttpRequestAdmission>,
        _failure_diagnostics: ResponseFailureDiagnostics,
        prior: DispatchedResponse,
    ) -> http::Response<S3HyperBody> {
        #[cfg(any(test, debug_assertions))]
        let trace_meta = prior.owner.meta();
        #[cfg(any(test, debug_assertions))]
        let diagnostic_message = format!(
            "HTTP response conversion produced InternalError for {} {} (has_query={}): {error}",
            trace_meta.method,
            trace_meta.path,
            trace_meta.query.has_query()
        );
        let replacement = super::conversion_failed(prior.owner, prior.raw.headers, error);
        let mut trace = ResponseBodyTrace::new(
            replacement.owner,
            500,
            replacement.raw.body.len() as u64,
            true,
        );
        let wire_ids = trace.owner.meta().wire_ids.clone();
        let replacement = replacement.raw;
        trace.emit_error_diagnostic(
            replacement
                .error_diagnostic
                .as_ref()
                .expect("mapped conversion diagnostic"),
        );
        #[cfg(any(test, debug_assertions))]
        if _failure_diagnostics.panic_on_500 || _failure_diagnostics.abort_on_500 {
            fail_on_500_diagnostic(diagnostic_message, _failure_diagnostics);
        }
        let mut response =
            http::Response::new(S3HyperBody::buffered(replacement.body, admission, trace));
        *response.status_mut() = http::StatusCode::INTERNAL_SERVER_ERROR;
        response.headers_mut().insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static("application/xml"),
        );
        response.headers_mut().insert(
            http::header::SERVER,
            http::HeaderValue::from_static(AWS_SERVER_HEADER_VALUE),
        );
        response.headers_mut().insert(
            http::header::HeaderName::from_static("x-amz-request-id"),
            http::header::HeaderValue::from_str(wire_ids.request_id())
                .expect("request id is a valid header value"),
        );
        response.headers_mut().insert(
            http::header::HeaderName::from_static("x-amz-id-2"),
            http::header::HeaderValue::from_str(wire_ids.host_id())
                .expect("host id is a valid header value"),
        );
        for (name, value) in replacement.headers {
            response.headers_mut().insert(
                http::header::HeaderName::from_bytes(name.as_bytes())
                    .expect("mapper validated conversion enrichment name"),
                http::header::HeaderValue::from_str(&value)
                    .expect("mapper validated conversion enrichment value"),
            );
        }
        response
    }

    let trace_meta = dispatched.owner.meta();
    let (cors_text, cors_wire) = std::mem::take(&mut dispatched.cors).into_parts();
    dispatched.raw.headers.extend(cors_text);
    dispatched.raw.wire_headers.extend(cors_wire);
    if dispatched.close {
        dispatched.raw.close_connection();
    }
    let resp = &dispatched.raw;
    let outgoing_streaming = resp.stream.is_some()
        || dispatched
            .owner
            .mapped_failure()
            .is_some_and(|mapped| mapped.is_xml());
    let body_len = if resp.stream.is_some() {
        resp.headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("Content-Length"))
            .and_then(|(_, value)| value.parse::<u64>().ok())
            .unwrap_or(0)
    } else {
        resp.body.len() as u64
    };
    #[cfg(any(test, debug_assertions))]
    if (failure_diagnostics.panic_on_500 || failure_diagnostics.abort_on_500)
        && resp.status_code == 500
    {
        let body = String::from_utf8_lossy(&resp.body);
        let diagnostic_suffix = resp
            .error_diagnostic
            .as_ref()
            .map(|diagnostic| {
                format!(
                    " cause_label={} cause_chain={}",
                    diagnostic.cause_label, diagnostic.cause_chain
                )
            })
            .unwrap_or_default();
        if let Some(diagnostic) = resp.error_diagnostic.as_ref() {
            let summary = observability::RequestSummary {
                method: &trace_meta.method,
                path: &trace_meta.path,
                query: trace_meta.query,
                status_code: resp.status_code,
                streaming: outgoing_streaming,
                body_len,
                bytes_sent: 0,
                lifetime_us: trace_meta.started_at.elapsed().as_micros(),
            };
            let _ = observability::emit_request_error(
                &trace_meta.context,
                TRACE_TARGET,
                summary,
                "response_body",
                diagnostic.error_code,
                diagnostic.cause_label,
            );
            let _ = observability::emit_http_500_cause_chain(
                &trace_meta.context,
                TRACE_TARGET,
                summary,
                diagnostic.cause_label,
                &diagnostic.cause_chain,
            );
        }
        fail_on_500_diagnostic(
            format!(
                "server produced HTTP 500 response for {} {} (has_query={}){}: {body}",
                trace_meta.method,
                trace_meta.path,
                trace_meta.query.has_query(),
                diagnostic_suffix
            ),
            failure_diagnostics,
        );
    }
    let status = match http::StatusCode::from_u16(resp.status_code) {
        Ok(status) => status,
        Err(err) => {
            return internal_error_response(
                contracts::ConversionFailure::Status {
                    _status: resp.status_code,
                    source: err,
                },
                admission,
                failure_diagnostics,
                dispatched,
            )
        }
    };
    let mut has_request_id_header = false;
    let mut has_host_id_header = false;
    let mut has_server_header = false;
    let mut validated_headers =
        Vec::with_capacity(resp.headers.len() + resp.wire_headers.len() + 2);
    for (name, value) in &resp.headers {
        let parsed_name = match http::header::HeaderName::from_bytes(name.as_bytes()) {
            Ok(name) => name,
            Err(err) => {
                return internal_error_response(
                    contracts::ConversionFailure::HeaderName {
                        _name: name.clone(),
                        source: err,
                    },
                    admission,
                    failure_diagnostics,
                    dispatched,
                )
            }
        };
        let parsed_value = match http::header::HeaderValue::from_str(value) {
            Ok(value) => value,
            Err(err) => {
                return internal_error_response(
                    contracts::ConversionFailure::HeaderValue {
                        _name: name.clone(),
                        source: err,
                    },
                    admission,
                    failure_diagnostics,
                    dispatched,
                )
            }
        };
        if parsed_name == http::header::HeaderName::from_static("x-amz-request-id") {
            has_request_id_header = true;
        }
        if parsed_name == http::header::HeaderName::from_static("x-amz-id-2") {
            has_host_id_header = true;
        }
        if parsed_name == http::header::SERVER {
            has_server_header = true;
        }
        validated_headers.push((parsed_name, parsed_value));
    }
    for (name, value) in &resp.wire_headers {
        let parsed_name = match http::header::HeaderName::from_bytes(name.as_bytes()) {
            Ok(name) => name,
            Err(err) => {
                return internal_error_response(
                    contracts::ConversionFailure::HeaderName {
                        _name: name.clone(),
                        source: err,
                    },
                    admission,
                    failure_diagnostics,
                    dispatched,
                )
            }
        };
        let parsed_value = match http::header::HeaderValue::from_bytes(value) {
            Ok(value) => value,
            Err(err) => {
                return internal_error_response(
                    contracts::ConversionFailure::HeaderValue {
                        _name: name.clone(),
                        source: err,
                    },
                    admission,
                    failure_diagnostics,
                    dispatched,
                )
            }
        };
        validated_headers.push((parsed_name, parsed_value));
    }
    if resp.include_wire_ids && !has_request_id_header {
        validated_headers.push((
            http::header::HeaderName::from_static("x-amz-request-id"),
            http::header::HeaderValue::from_str(trace_meta.wire_ids.request_id())
                .expect("request id is a valid header value"),
        ));
    }
    if resp.include_wire_ids && !has_host_id_header {
        validated_headers.push((
            http::header::HeaderName::from_static("x-amz-id-2"),
            http::header::HeaderValue::from_str(trace_meta.wire_ids.host_id())
                .expect("host id is a valid header value"),
        ));
    }
    if !has_server_header {
        validated_headers.push((
            http::header::SERVER,
            http::header::HeaderValue::from_static(AWS_SERVER_HEADER_VALUE),
        ));
    }
    let first_read = if resp.stream.is_some() {
        if let Some(contract) = dispatched
            .owner
            .contract()
            .filter(|contract| contract.has_outgoing_body(resp.status_code))
        {
            match contract.take_first_read() {
                Ok(first) => Some(first),
                Err(reason) => {
                    return internal_error_response(
                        contracts::ConversionFailure::ReadStart { _reason: reason },
                        admission,
                        failure_diagnostics,
                        dispatched,
                    )
                }
            }
        } else {
            None
        }
    } else {
        None
    };
    let trace = ResponseBodyTrace::new(
        dispatched.owner,
        resp.status_code,
        body_len,
        outgoing_streaming,
    );
    let resp = dispatched.raw;
    let error_diagnostic = resp.error_diagnostic;
    let mut body = match resp.stream {
        Some(stream) => {
            S3HyperBody::streaming(stream, admission, stream_read_chunk_size, trace, first_read)
        }
        None => S3HyperBody::buffered(resp.body, admission, trace),
    };
    if let Some(diagnostic) = &error_diagnostic {
        if let Some(trace) = body.trace.as_mut() {
            trace.emit_error_diagnostic(diagnostic);
        }
    }
    let mut response = http::Response::new(body);
    *response.status_mut() = status;
    for (name, value) in validated_headers {
        response.headers_mut().insert(name, value);
    }
    dispatched.overrides.apply(response.headers_mut());
    response
}

#[cfg(test)]
impl std::ops::Deref for DispatchedResponse {
    type Target = S3Response;
    fn deref(&self) -> &Self::Target {
        &self.raw
    }
}

#[cfg(test)]
impl DispatchedResponse {
    pub(in crate::http) fn into_test_body_bytes(self) -> Result<Vec<u8>, ServerError> {
        self.raw.into_test_body_bytes()
    }

    pub(in crate::http::contracts) fn inject_invalid_status(&mut self) {
        self.raw.status_code = 99;
    }

    pub(in crate::http::contracts) fn inject_invalid_header_name(&mut self) {
        self.raw
            .headers
            .push(("private\nheader-name".into(), "value".into()));
    }

    pub(in crate::http::contracts) fn inject_invalid_header_value(&mut self) {
        self.raw
            .headers
            .push(("X-Conversion-Fault".into(), "private\nheader-value".into()));
    }
}
