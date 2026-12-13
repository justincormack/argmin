// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

/// Actual failed conversion, not a caller-selected public status or stage.
/// Display/Debug never disclose invalid header input to client diagnostics.
pub(in crate::http) enum ConversionFailure {
    Status {
        _status: u16,
        source: http::status::InvalidStatusCode,
    },
    HeaderName {
        _name: String,
        source: http::header::InvalidHeaderName,
    },
    HeaderValue {
        _name: String,
        source: http::header::InvalidHeaderValue,
    },
    ReadStart {
        _reason: &'static str,
    },
    Binding {
        reason: &'static str,
    },
}
impl ConversionFailure {
    fn label(&self) -> &'static str {
        match self {
            Self::Status { .. } => "invalid_response_status",
            Self::HeaderName { .. } => "invalid_response_header_name",
            Self::HeaderValue { .. } => "invalid_response_header_value",
            Self::ReadStart { .. } => "invalid_response_read_start",
            Self::Binding { reason } => reason,
        }
    }
}
impl std::fmt::Debug for ConversionFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("ConversionFailure")
            .field(&self.label())
            .finish()
    }
}
impl std::fmt::Display for ConversionFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.label())
    }
}
impl std::error::Error for ConversionFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Status { source, .. } => Some(source),
            Self::HeaderName { source, .. } => Some(source),
            Self::HeaderValue { source, .. } => Some(source),
            Self::ReadStart { .. } | Self::Binding { .. } => None,
        }
    }
}

pub(super) struct ConversionContext {
    pub(super) _source: Arc<ConversionFailure>,
    // A replacement error must not release the original mapped failure while
    // its new error document is still queued in Hyper/the transport.
    _prior: Option<Arc<MappedFailure>>,
}

pub(in crate::http::contracts) fn failed(
    mut response: S3Response,
    error: ConversionFailure,
    wire_ids: &WireResponseIds,
) -> S3Response {
    let prior = response.mapped_failure.take();
    // A malformed public carrier cannot replace the sealed original context.
    let contract = prior
        .as_ref()
        .map(|prior| Arc::clone(&prior.contract))
        .or_else(|| response.contract.take())
        .unwrap_or_else(|| Contract::protocol(wire_ids));
    let source = Arc::new(error);
    let mut cause_chain = format!("response_conversion>{}", source.label());
    if let Some(prior) = prior.as_ref() {
        cause_chain.push('>');
        cause_chain.push_str(&prior.diagnostic.cause_chain);
    }
    let diagnostic = ErrorDiagnostic {
        status_code: 500,
        error_code: "InternalError",
        cause_label: "response_conversion_failed",
        cause_chain,
    };
    let internal = Arc::new(ServerError::InternalError {
        reason: "HTTP response conversion failed".to_string(),
    });
    let identity = if let ConversionFailure::Binding { reason } = source.as_ref() {
        invariant(
            &Authority {
                contract: Arc::clone(&contract),
                stage: Stage::ResponseConversion,
            },
            &internal,
            policy_for(wire_ids),
            reason,
        )
    } else {
        Identity::ConversionInternal
    };
    let mut replacement = S3Response::error_with_ids(&internal, &contract.resource, wire_ids);
    replacement.body = replacement
        .stream
        .as_mut()
        .expect("serialized conversion error document")
        .take_buffered_bytes()
        .expect("conversion document is infallible serialized data");
    replacement.stream = None;
    // Only admitted CORS enrichment survives replacement. Validate it here so
    // the final conversion cannot recursively fail on an invalid enrichment.
    replacement
        .headers
        .extend(response.headers.drain(..).filter(|(name, value)| {
            let lower = name.to_ascii_lowercase();
            (lower.starts_with("access-control-") || lower == "vary")
                && http::header::HeaderName::from_bytes(name.as_bytes()).is_ok()
                && http::header::HeaderValue::from_str(value).is_ok()
        }));
    replacement.error_diagnostic = Some(diagnostic.clone());
    replacement.include_wire_ids = true;
    let mapped = Arc::new(MappedFailure {
        source: internal,
        payload: PayloadBinding::Buffered(ResponseShape::capture(&replacement)),
        _worker_panic: None,
        _conversion: Some(ConversionContext {
            _source: source,
            _prior: prior,
        }),
        _admission_failure: None,
        _request_worker: None,
        #[cfg(test)]
        _release: super::super::testing::take_mapped_release(wire_ids.host_id()),
        stage: Stage::ResponseConversion,
        identity,
        channel: Channel::OrdinaryXml,
        wire_ids: wire_ids.clone(),
        diagnostic,
        contract: Arc::clone(&contract),
    });
    replacement.contract = Some(contract);
    replacement.mapped_failure = Some(Arc::clone(&mapped));
    #[cfg(test)]
    super::super::testing::mapped_created(wire_ids.host_id(), mapped.test_observation());
    mapped.observe("conversion_failed");
    replacement
}
