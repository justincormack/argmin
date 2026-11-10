// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

/// A fixed-size fingerprint binds the rendered document without retaining a
/// second potentially large XML allocation. This is not semantic authority:
/// only the mapper, after selecting the identity, can seal this binding.
pub(super) struct ResponseShape {
    status: u16,
    body_len: usize,
    body_digest: [u8; 32],
    headers: Vec<(String, String)>,
    include_wire_ids: bool,
    diagnostic_present: bool,
}

pub(super) enum PayloadBinding {
    Buffered(ResponseShape),
    Abort,
}

fn semantic_headers(headers: &[(String, String)]) -> Vec<(String, String)> {
    let mut result: Vec<_> = headers
        .iter()
        .filter_map(|(name, value)| {
            let name = name.to_ascii_lowercase();
            // Admitted CORS enrichment is deliberately applied after mapping.
            if name.starts_with("access-control-") || name == "vary" {
                None
            } else {
                Some((name, value.clone()))
            }
        })
        .collect();
    result.sort_unstable();
    result
}

impl ResponseShape {
    pub(super) fn capture(response: &S3Response) -> Self {
        assert!(
            response.stream.is_none(),
            "cannot seal a fallible mapped payload"
        );
        Self {
            status: response.status_code,
            body_len: response.body.len(),
            body_digest: checksum::sha256::digest(&response.body),
            headers: semantic_headers(&response.headers),
            include_wire_ids: response.include_wire_ids,
            diagnostic_present: response.error_diagnostic.is_some(),
        }
    }
}

impl MappedFailure {
    pub(in crate::http) fn validate_response(
        &self,
        response: &S3Response,
        ids: &WireResponseIds,
    ) -> Result<(), &'static str> {
        let PayloadBinding::Buffered(shape) = &self.payload else {
            return Err("abort_channel_has_no_replacement_document");
        };
        if &self.wire_ids != ids {
            return Err("mapped_response_wire_ids_changed");
        }
        if !response
            .contract
            .as_ref()
            .is_some_and(|contract| Arc::ptr_eq(contract, &self.contract))
        {
            return Err("mapped_response_contract_changed");
        }
        if response.status_code != shape.status
            || response.include_wire_ids != shape.include_wire_ids
        {
            return Err("mapped_response_status_changed");
        }
        if response.stream.is_some()
            || response.body.len() != shape.body_len
            || checksum::sha256::digest(&response.body) != shape.body_digest
        {
            return Err("mapped_response_payload_changed");
        }
        let mut headers = semantic_headers(&response.headers);
        // The request-body transport owner can require connection closure
        // after selecting the document. Permit exactly one added close field,
        // never replacement/removal of a sealed field or arbitrary connection
        // options (including duplicate close fields).
        if !shape.headers.iter().any(|(name, _)| name == "connection") {
            if let Some(index) = headers
                .iter()
                .position(|(name, value)| name == "connection" && value == "close")
            {
                headers.remove(index);
            }
        }
        if headers != shape.headers {
            return Err("mapped_response_headers_changed");
        }
        if response.error_diagnostic.is_some() != shape.diagnostic_present
            || response
                .error_diagnostic
                .as_ref()
                .is_some_and(|diagnostic| diagnostic != &self.diagnostic)
        {
            return Err("mapped_response_diagnostic_changed");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn missing_response(frontend: &crate::http::HttpFrontend, ids: &WireResponseIds) -> S3Response {
        let (parts, ()) = http::Request::builder()
            .method("GET")
            .uri("/missing/key")
            .header("host", "localhost")
            .body(())
            .unwrap()
            .into_parts();
        let request = crate::http::S3Request::from_hyper(
            parts,
            bytes::Bytes::new(),
            crate::http::TransportSecurity::InsecureHttp,
            0,
        )
        .unwrap();
        frontend.handle_s3_request(&request, ids)
    }

    #[test]
    fn real_mapped_shape_allows_only_bounded_nonsemantic_enrichment() {
        let tmp = test_util::tempdir();
        let frontend = crate::http::tests::setup_frontend(tmp.path());
        let ids = WireResponseIds::new("shape-request", "shape-host");
        let mut response = missing_response(&frontend, &ids);
        assert_eq!(response.status_code, 404);
        let mapped = Arc::clone(response.mapped_failure.as_ref().unwrap());
        assert_eq!(mapped.validate_response(&response, &ids), Ok(()));
        // Shape-level controls, not an admission/CORS producer oracle.
        response.headers.push((
            "Access-Control-Allow-Origin".to_string(),
            "https://example.test".to_string(),
        ));
        response
            .headers
            .push(("Vary".to_string(), "Origin".to_string()));
        response
            .headers
            .push(("Connection".to_string(), "close".to_string()));
        assert_eq!(mapped.validate_response(&response, &ids), Ok(()));
        response
            .headers
            .push(("Connection".to_string(), "close".to_string()));
        assert_eq!(
            mapped.validate_response(&response, &ids),
            Err("mapped_response_headers_changed")
        );
        response.headers.pop();
        response.headers.last_mut().unwrap().1 = "keep-alive".to_string();
        assert_eq!(
            mapped.validate_response(&response, &ids),
            Err("mapped_response_headers_changed")
        );
        response.headers.pop();
        response.body[0] ^= 1;
        assert_eq!(
            mapped.validate_response(&response, &ids),
            Err("mapped_response_payload_changed")
        );
    }

    #[cfg(debug_assertions)]
    #[test]
    fn real_mapped_payload_tampering_is_a_debug_conversion_invariant() {
        let tmp = test_util::tempdir();
        let frontend = crate::http::tests::setup_frontend(tmp.path());
        let trace = crate::http::new_request_trace_context();
        let ids = WireResponseIds::new(trace.request_id(), "shape-host");
        let mut response = missing_response(&frontend, &ids);
        response.body[0] ^= 1;
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _response = crate::http::s3_response_to_hyper(
                response,
                None,
                4,
                crate::http::ResponseFailureDiagnostics::new(false, false),
                crate::http::ResponseTraceMeta::new(
                    trace,
                    Arc::from("shape-host"),
                    "GET",
                    "/missing/key",
                    "",
                ),
            );
        }))
        .expect_err("tampered mapped bytes must not cross the conversion boundary");
        let message = panic
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic.downcast_ref::<&str>().copied())
            .unwrap();
        assert!(message.contains("mapped_response_payload_changed"));
        assert!(message.contains("ResponseConversion"));
    }
}
