// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[derive(Clone, Copy, Debug)]
enum Fault {
    Status,
    HeaderName,
    HeaderValue,
    Unprimed,
}

async fn conversion_owners_survive_transport(cancel: bool, trace_path: &std::path::Path) {
    use crate::http::contracts::ConversionFailure;
    const HOST: &str = "lifetime-conversion";
    for prior_error in [false, true] {
        for fault in [
            Fault::Status,
            Fault::HeaderName,
            Fault::HeaderValue,
            Fault::Unprimed,
        ] {
            if prior_error && matches!(fault, Fault::Unprimed) {
                continue;
            }
            let before = observability::metrics_snapshot().inflight_requests;
            let tmp = test_util::tempdir();
            let mut frontend = crate::http::tests::setup_frontend(tmp.path());
            frontend.host_id = Arc::from(HOST);
            let path = if prior_error {
                "/missing/key"
            } else {
                "/contract-bucket/key"
            };
            let (raw_request, epoch) = if prior_error {
                (
                    "GET /missing/key HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
                        .to_string(),
                    0,
                )
            } else {
                let signed = crate::http::tests::setup_scoped_worker_object(
                    &frontend,
                    b"private successful object bytes",
                );
                let mut raw = format!("GET {} HTTP/1.1\r\n", signed.uri);
                for (name, value) in &signed.headers {
                    raw.push_str(&format!("{name}: {}\r\n", value.to_str().unwrap()));
                }
                raw.push_str("Connection: close\r\n\r\n");
                (raw, signed.request_epoch_seconds)
            };
            let frontend = Arc::new(frontend);
            let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
            let registry = Arc::new(CommitRegistry::default());
            let (observed_tx, observed_rx) = mpsc::channel();
            let _observer =
                crate::http::contracts::testing::observe_host(HOST, move |observation| {
                    let _ = observed_tx.send(observation);
                });
            _observer.use_production_policy();
            let (dropped_tx, dropped_rx) = oneshot::channel();
            let dropped_tx = Arc::new(Mutex::new(Some(dropped_tx)));
            let (blocked_tx, blocked_rx) = oneshot::channel();
            let state = Arc::new(Mutex::new(FlushGateState {
                accepted: Vec::with_capacity(16 * 1024),
                allowed: false,
                blocked: Some(blocked_tx),
                waiter: None,
            }));
            let io = TokioIo::new(TrackedIo::new(
                FlushGateIo {
                    request: bytes::Bytes::from(raw_request),
                    state: Arc::clone(&state),
                },
                Arc::clone(&registry),
            ));
            let (intake_tx, intake_rx) = mpsc::channel();
            let service = {
                let semaphore = Arc::clone(&semaphore);
                hyper::service::service_fn(move |request: http::Request<hyper::body::Incoming>| {
                    let frontend = Arc::clone(&frontend);
                    let intake_tx = intake_tx.clone();
                    let semaphore = Arc::clone(&semaphore);
                    let registry = Arc::clone(&registry);
                    let dropped_tx = Arc::clone(&dropped_tx);
                    async move {
                        let slot = registry.begin_request(false);
                        let admission = crate::http::HttpRequestAdmission::new(
                            semaphore.acquire_owned().await.unwrap(),
                        );
                        let (parts, body) = request.into_parts();
                        let bytes = http_body_util::BodyExt::collect(body)
                            .await
                            .unwrap()
                            .to_bytes();
                        let intake = crate::http::request::RequestIntake::new(
                            parts,
                            Arc::from(HOST),
                            crate::http::EndpointKind::S3Only,
                            crate::http::TransportSecurity::InsecureHttp,
                            None,
                            None,
                            epoch,
                        );
                        let trace = intake.context().context.clone();
                        intake_tx.send(trace.clone()).unwrap();
                        let request = intake.parse(bytes, admission.clone()).unwrap();
                        let mut response = frontend.handle_service_request(request);
                        assert_eq!(response.status_code(), if prior_error { 404 } else { 200 });
                        if !matches!(fault, Fault::Unprimed) {
                            response = crate::http::contracts::prime(response, 4);
                        }
                        response.close_connection();
                        response.close_connection();
                        match fault {
                            Fault::Status => response.inject_invalid_status(),
                            Fault::HeaderName => response.inject_invalid_header_name(),
                            Fault::HeaderValue => response.inject_invalid_header_value(),
                            Fault::Unprimed => {}
                        }
                        // Conversion can run outside dispatch, even under an unrelated trace.
                        let _other = observability::AttachedTrace::new(
                            crate::http::new_request_trace_context(),
                        );
                        let response = crate::http::s3_response_to_hyper(
                            response,
                            Some(admission),
                            4,
                            crate::http::ResponseFailureDiagnostics::new(false, false),
                        );
                        assert_eq!(response.status(), http::StatusCode::INTERNAL_SERVER_ERROR);
                        assert_eq!(response.headers()["x-amz-request-id"], trace.request_id());
                        assert_eq!(response.headers()["x-amz-id-2"], HOST);
                        assert_eq!(response.headers()["connection"], "close");
                        slot.attach_response(response.body());
                        let dropped = dropped_tx.lock().unwrap().take();
                        Ok::<_, std::convert::Infallible>(response.map(|body| BodyDropProbe {
                            inner: Some(body),
                            dropped,
                        }))
                    }
                })
            };
            let mut connection = tokio::spawn(async move {
                hyper::server::conn::http1::Builder::new()
                    .serve_connection(io, service)
                    .await
            });
            tokio::select! {
                result = dropped_rx => result.expect("converted body drop"),
                result = &mut connection => panic!("conversion response ended before its final-flush barrier: {result:?}"),
            }
            blocked_rx
                .await
                .expect("converted final framing flush barrier");
            let prior = if prior_error {
                let prior = observed_rx
                    .try_recv()
                    .expect("original real dispatcher mapping");
                assert_eq!(prior.identity, "GetMissingBucket");
                assert_eq!(prior.stage, "Admission");
                assert!(
                    prior.source.upgrade().is_some(),
                    "conversion must retain original mapped source"
                );
                Some(prior)
            } else {
                None
            };
            let converted = observed_rx.try_recv().expect("actual conversion mapping");
            assert_eq!(converted.profile, "Get { conditional: false }");
            assert_eq!(converted.stage, "ResponseConversion");
            assert_eq!(converted.identity, "ConversionInternal");
            assert_eq!(converted.channel, "OrdinaryXml");
            assert_eq!(converted.wire_status, 500);
            assert!(converted.source.upgrade().is_some());
            let conversion_source = converted
                .conversion_source
                .as_ref()
                .expect("original typed conversion source");
            let source = conversion_source
                .upgrade()
                .expect("conversion source survives Hyper body drop");
            match (fault, source.as_ref()) {
                (Fault::Status, ConversionFailure::Status { _status: 99, .. }) => {}
                (Fault::HeaderName, ConversionFailure::HeaderName { _name, .. }) => {
                    assert_eq!(_name, "private\nheader-name")
                }
                (Fault::HeaderValue, ConversionFailure::HeaderValue { _name, .. }) => {
                    assert_eq!(_name, "X-Conversion-Fault")
                }
                (Fault::Unprimed, ConversionFailure::ReadStart { _reason }) => {
                    assert_eq!(
                        *_reason,
                        "GetObject stream was not primed exactly once before response handoff"
                    )
                }
                _ => panic!("wrong retained conversion source: {fault:?} {source:?}"),
            }
            assert_eq!(
                std::error::Error::source(source.as_ref()).is_some(),
                !matches!(fault, Fault::Unprimed)
            );
            drop(source);
            assert_eq!(semaphore.available_permits(), 0);
            assert_eq!(
                observability::metrics_snapshot().inflight_requests,
                before + 1
            );
            let raw = String::from_utf8(state.lock().unwrap().accepted.clone()).unwrap();
            let (head, wire_body) = raw.split_once("\r\n\r\n").unwrap();
            assert!(head.starts_with("HTTP/1.1 500 Internal Server Error\r\n"));
            let lower = head.to_ascii_lowercase();
            for forbidden in [
                "content-length:",
                "etag:",
                "last-modified:",
                "x-amz-server-side-encryption:",
                "x-conversion-fault:",
            ] {
                assert!(!lower.contains(forbidden), "conversion leaked {forbidden}");
            }
            assert!(lower.contains("content-type: application/xml\r\n"));
            assert!(lower.contains("server: amazons3\r\n"));
            let request_id = head
                .lines()
                .find_map(|line| line.strip_prefix("x-amz-request-id: "))
                .unwrap()
                .trim();
            let intake = intake_rx.try_recv().unwrap();
            assert_eq!(request_id, intake.request_id());
            let (length, chunk) = wire_body.split_once("\r\n").unwrap();
            let length = usize::from_str_radix(length, 16).unwrap();
            assert_eq!(&chunk[length..], "\r\n0\r\n\r\n");
            assert_eq!(&chunk[..length], format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InternalError</Code><Message>We encountered an internal error. Please try again.</Message><Resource>{path}</Resource><RequestId>{request_id}</RequestId></Error>"));
            assert!(!raw.contains("private"));
            if cancel {
                connection.abort();
                assert!(connection.await.unwrap_err().is_cancelled());
            } else {
                let waiter = {
                    let mut state = state.lock().unwrap();
                    state.allowed = true;
                    state.waiter.take()
                };
                waiter.expect("converted final-flush waker").wake();
                connection.await.unwrap().unwrap();
            }
            let log = std::fs::read_to_string(trace_path).unwrap();
            let lifecycle = log
                .lines()
                .filter(|line| {
                    line.contains(" event=mapped_error_lifetime ")
                        && line.contains(&format!(" request_id={request_id} "))
                })
                .collect::<Vec<_>>();
            let terminal = if cancel {
                "transport_cancelled"
            } else {
                "transport_flushed"
            };
            for phase in ["conversion_failed", terminal] {
                let event = lifecycle
                    .iter()
                    .find(|line| line.ends_with(&format!(" outcome={phase}")))
                    .unwrap_or_else(|| panic!("missing {phase} for {request_id}: {lifecycle:?}"));
                assert!(
                    event.contains(&format!(" trace_id={} ", intake.trace_id())),
                    "{event}"
                );
            }
            assert!(converted.source.upgrade().is_none());
            assert!(conversion_source.upgrade().is_none());
            if let Some(prior) = prior {
                assert!(prior.source.upgrade().is_none());
            }
            assert_eq!(semaphore.available_permits(), 1);
            assert_eq!(observability::metrics_snapshot().inflight_requests, before);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn real_conversion_failures_retain_trace_and_sources_until_flush_or_cancellation() {
    let tmp = test_util::tempdir();
    let path = tmp.path().join("conversion.trace");
    assert!(observability::configure_with_options(
        true,
        Some("server_http"),
        Some(path.to_str().unwrap()),
        true,
    ));
    for cancel in [false, true] {
        conversion_owners_survive_transport(cancel, &path).await;
    }
}

#[tokio::test]
async fn dispatch_and_close_preserve_each_intake_identity_and_missing_bucket_document() {
    use crate::http::{
        request::RequestIntake, EndpointKind, HttpRequestAdmission, TransportSecurity,
    };
    let tmp = test_util::tempdir();
    let frontend = crate::http::tests::setup_frontend(tmp.path());
    let slots = Arc::new(tokio::sync::Semaphore::new(2));
    let mut requests = Vec::new();
    for bucket in ["first-missing", "second-missing"] {
        let (parts, ()) = http::Request::get(format!("/{bucket}/key"))
            .header("host", "localhost")
            .body(())
            .unwrap()
            .into_parts();
        let intake = RequestIntake::new(
            parts,
            frontend.host_id.clone(),
            EndpointKind::S3Only,
            TransportSecurity::InsecureHttp,
            None,
            None,
            0,
        );
        let trace = intake.context().context.clone();
        let admission = HttpRequestAdmission::new(slots.clone().acquire_owned().await.unwrap());
        let request = intake.parse(bytes::Bytes::new(), admission).unwrap();
        requests.push((bucket, trace, request));
    }
    assert_ne!(requests[0].1.request_id(), requests[1].1.request_id());
    // Dispatch in reverse order with the other request's trace on this thread.
    let _other = observability::AttachedTrace::new(requests[0].1.clone());
    for (bucket, trace, request) in requests.into_iter().rev() {
        let mut response = frontend.handle_service_request(request);
        response.close_connection();
        response.close_connection();
        let response = crate::http::s3_response_to_hyper(
            response,
            None,
            8192,
            crate::http::ResponseFailureDiagnostics::new(false, false),
        );
        assert_eq!(response.status(), http::StatusCode::NOT_FOUND);
        assert_eq!(response.headers()["x-amz-request-id"], trace.request_id());
        assert_eq!(response.headers().get_all("connection").iter().count(), 1);
        assert_eq!(response.headers()["connection"], "close");
        let body = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(
            body,
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <Error><Code>NoSuchBucket</Code><Message>The specified bucket does not exist</Message>\
             <BucketName>{bucket}</BucketName><RequestId>{}</RequestId><HostId>{}</HostId></Error>",
                trace.request_id(),
                frontend.host_id,
            )
        );
    }
}
