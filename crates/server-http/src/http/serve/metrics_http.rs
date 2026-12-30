// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One private diagnostics request. Never attach this service to the S3 router.

use std::convert::Infallible;
use std::fmt::Write as _;
use std::time::Duration;

use bytes::Bytes;
use http::{header, Method, Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Body;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::net::UnixStream;

use super::{FrontendMetrics, FrontendMetricsSnapshot};

/// Serve a single already-authorized Unix connection under one absolute deadline.
pub async fn serve_metrics_connection(stream: UnixStream, metrics: FrontendMetrics) {
    let service = service_fn(move |request| {
        std::future::ready(Ok::<_, Infallible>(response(request, || {
            metrics.snapshot()
        })))
    });
    let connection = http1::Builder::new()
        .keep_alive(false)
        .max_headers(32)
        .max_buf_size(8192)
        .serve_connection(TokioIo::new(stream), service);
    let _ = tokio::time::timeout(Duration::from_secs(2), connection).await;
}

fn response(
    request: Request<impl Body>,
    snapshot: impl FnOnce() -> Option<FrontendMetricsSnapshot>,
) -> Response<Full<Bytes>> {
    let mut response = Response::builder().header(header::CACHE_CONTROL, "no-store");
    let uri = request.uri();
    if request.method() != Method::GET
        || uri.scheme().is_some()
        || uri.authority().is_some()
        || uri.path() != "/v1/metrics"
        || uri.query().is_some()
        || request.headers().contains_key(header::UPGRADE)
        || request.headers().contains_key(header::TRANSFER_ENCODING)
        || request.body().size_hint().exact() != Some(0)
    {
        return response
            .status(StatusCode::BAD_REQUEST)
            .body(Full::default())
            .unwrap();
    }
    let Some(snapshot) = snapshot() else {
        return response
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .body(Full::default())
            .unwrap();
    };
    // Names come only from the fixed gauge table. No input or debug text.
    let mut body = String::new();
    for (name, value) in snapshot.iter_named() {
        writeln!(body, "{name} {value}").unwrap();
    }
    if body.len() > 1024 {
        return response
            .status(StatusCode::INTERNAL_SERVER_ERROR)
            .body(Full::default())
            .unwrap();
    }
    response = response.header(header::CONTENT_TYPE, "text/plain; charset=utf-8");
    response.body(Full::new(Bytes::from(body))).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diagnostics_rejects_non_metrics_requests_before_snapshot() {
        for (method, uri, header, payload) in [
            ("POST", "/v1/metrics", "x-test", ""),
            ("GET", "/v1/metrics?", "x-test", ""),
            ("GET", "/v1/metrics?key=secret", "x-test", ""),
            ("GET", "/v1/metrics", "upgrade", ""),
            ("GET", "/v1/metrics", "transfer-encoding", ""),
            ("GET", "/v1/metrics", "x-test", "secret"),
            ("GET", "http://example.com/v1/metrics", "x-test", ""),
            ("GET", "/__argmin/debug/metrics", "x-test", ""),
        ] {
            let request = Request::builder()
                .method(method)
                .uri(uri)
                .header(header, "secret")
                .body(Full::new(Bytes::from_static(payload.as_bytes())))
                .unwrap();
            let result = response(request, || panic!("unexpected snapshot: {method} {uri}"));
            assert_eq!(result.status(), StatusCode::BAD_REQUEST);
            assert_eq!(result.body().size_hint().exact(), Some(0));
        }
        let request = Request::builder()
            .uri("/v1/metrics")
            .body(Full::<Bytes>::default())
            .unwrap();
        let result = response(request, || None);
        assert_eq!(result.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(result.body().size_hint().exact(), Some(0));
    }
}
