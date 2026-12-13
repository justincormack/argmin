// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::{net::IpAddr, sync::Arc};

use super::{S3Request, TlsProtocolVersion, TransportSecurity};
use crate::error::ServerError;
use crate::http::{
    contracts::DispatchReceipt, new_request_trace_context, router::EndpointKind,
    HttpRequestAdmission, ResponseTraceMeta,
};

/// Own the HTTP head from intake through parsing. Even a failed parse belongs
/// to the trace created here, before admission or body collection.
pub(in crate::http) struct RequestIntake {
    parts: http::request::Parts,
    context: ResponseTraceMeta,
    endpoint: EndpointKind,
    transport_security: TransportSecurity,
    tls_version: Option<TlsProtocolVersion>,
    source_ip: Option<IpAddr>,
    epoch: u64,
}

impl RequestIntake {
    pub(in crate::http) fn new(
        parts: http::request::Parts,
        host_id: Arc<str>,
        endpoint: EndpointKind,
        transport_security: TransportSecurity,
        tls_version: Option<TlsProtocolVersion>,
        source_ip: Option<IpAddr>,
        epoch: u64,
    ) -> Self {
        let context = ResponseTraceMeta::new(
            new_request_trace_context(),
            host_id,
            parts.method.as_str(),
            parts.uri.path(),
            parts.uri.query().unwrap_or_default(),
        );
        Self {
            parts,
            context,
            endpoint,
            transport_security,
            tls_version,
            source_ip,
            epoch,
        }
    }

    pub(in crate::http) fn endpoint(&self) -> EndpointKind {
        self.endpoint
    }

    pub(in crate::http) fn parts(&self) -> &http::request::Parts {
        &self.parts
    }

    pub(in crate::http) fn context(&self) -> &ResponseTraceMeta {
        &self.context
    }

    pub(in crate::http) fn parse(
        self,
        body: bytes::Bytes,
        admission: HttpRequestAdmission,
    ) -> Result<ServiceRequest, ServerError> {
        let request = S3Request::from_hyper_with_source_ip(
            self.parts,
            body,
            self.transport_security,
            self.source_ip,
            self.epoch,
        )?
        .with_tls_version(self.tls_version)
        .with_http_admission(admission);
        Ok(ServiceRequest {
            request,
            context: self.context,
            endpoint: self.endpoint,
            receipt: None,
        })
    }
}

/// The parsed request and its intake identity travel together into dispatch.
///
/// ```compile_fail,E0616
/// use server_http::http::request::ServiceRequest;
/// fn substitute(mut second: ServiceRequest, first: ServiceRequest) {
///     second.context = first.context;
/// }
/// ```
///
/// ```compile_fail,E0616
/// use server_http::http::request::ServiceRequest;
/// fn substitute(mut second: ServiceRequest, first: ServiceRequest) {
///     second.request = first.request;
/// }
/// ```
pub struct ServiceRequest {
    request: S3Request,
    context: ResponseTraceMeta,
    endpoint: EndpointKind,
    receipt: Option<Arc<DispatchReceipt>>,
}

impl ServiceRequest {
    pub(in crate::http) fn direct(request: S3Request, host_id: Arc<str>) -> Self {
        let context = ResponseTraceMeta::new(
            new_request_trace_context(),
            host_id,
            request.method.as_str(),
            request.path(),
            request.query_string(),
        );
        Self {
            request,
            context,
            endpoint: EndpointKind::S3Only,
            receipt: None,
        }
    }

    /// The trace assigned before parsing this request.
    #[must_use]
    pub fn trace(&self) -> &observability::TraceContext {
        &self.context.context
    }

    pub(in crate::http) fn request(&self) -> &S3Request {
        &self.request
    }

    pub(in crate::http) fn context(&self) -> &ResponseTraceMeta {
        &self.context
    }

    pub(in crate::http) fn endpoint(&self) -> EndpointKind {
        self.endpoint
    }

    pub(in crate::http) fn track_dispatch(&mut self) -> Arc<DispatchReceipt> {
        Arc::clone(
            self.receipt
                .get_or_insert_with(|| Arc::new(DispatchReceipt::new(self.context.clone()))),
        )
    }

    pub(in crate::http) fn receipt(&self) -> Option<&DispatchReceipt> {
        self.receipt.as_deref()
    }
}
