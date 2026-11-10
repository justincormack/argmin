// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[derive(Clone, Copy, Debug)]
enum Fault {
    Status,
    HeaderName,
    HeaderValue,
    Unprimed,
    StatusBinding,
    PayloadBinding,
    HeaderBinding,
    WireIdsBinding,
    ContractBinding,
    DiagnosticBinding,
}
impl Fault {
    fn binding_reason(self) -> Option<&'static str> {
        Some(match self {
            Self::StatusBinding => "mapped_response_status_changed",
            Self::PayloadBinding => "mapped_response_payload_changed",
            Self::HeaderBinding => "mapped_response_headers_changed",
            Self::WireIdsBinding => "mapped_response_wire_ids_changed",
            Self::ContractBinding => "mapped_response_contract_changed",
            Self::DiagnosticBinding => "mapped_response_diagnostic_changed",
            _ => return None,
        })
    }
}

async fn conversion_owners_survive_transport(cancel: bool) {
    use crate::http::contracts::ConversionFailure;
    const HOST: &str = "lifetime-conversion";
    for prior_error in [false, true] {
        for fault in [
            Fault::Status,
            Fault::HeaderName,
            Fault::HeaderValue,
            Fault::Unprimed,
            Fault::StatusBinding,
            Fault::PayloadBinding,
            Fault::HeaderBinding,
            Fault::WireIdsBinding,
            Fault::ContractBinding,
            Fault::DiagnosticBinding,
        ] {
            if (prior_error && matches!(fault, Fault::Unprimed))
                || (!prior_error && fault.binding_reason().is_some())
            {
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
            let service = {
                let semaphore = Arc::clone(&semaphore);
                hyper::service::service_fn(move |request: http::Request<hyper::body::Incoming>| {
                    let frontend = Arc::clone(&frontend);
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
                        let request = crate::http::S3Request::from_hyper(
                            parts,
                            bytes,
                            crate::http::TransportSecurity::InsecureHttp,
                            epoch,
                        )
                        .unwrap()
                        .with_http_admission(admission.clone());
                        let trace = crate::http::new_request_trace_context();
                        let ids = crate::http::WireResponseIds::new(
                            if matches!(fault, Fault::WireIdsBinding) {
                                "private-stale-request-id"
                            } else {
                                trace.request_id()
                            },
                            HOST,
                        );
                        let mut response = frontend.handle_s3_request(&request, &ids);
                        assert_eq!(response.status_code, if prior_error { 404 } else { 200 });
                        if !matches!(fault, Fault::Unprimed) {
                            response = crate::http::contracts::prime(response, 4, &ids);
                        }
                        match fault {
                            Fault::Status => response.status_code = 99,
                            Fault::HeaderName => response
                                .headers
                                .push(("private\nheader-name".to_string(), "value".to_string())),
                            Fault::HeaderValue => response.headers.push((
                                "X-Conversion-Fault".to_string(),
                                "private\nheader-value".to_string(),
                            )),
                            Fault::Unprimed | Fault::WireIdsBinding => {}
                            Fault::StatusBinding => response.status_code = 409,
                            Fault::PayloadBinding => response.body[0] ^= 1,
                            Fault::HeaderBinding => response
                                .headers
                                .push(("ETag".to_string(), "private validator".to_string())),
                            Fault::ContractBinding => response.contract = None,
                            Fault::DiagnosticBinding => {
                                response.error_diagnostic.as_mut().unwrap().cause_chain =
                                    "private diagnostic".to_string()
                            }
                        }
                        let response = crate::http::s3_response_to_hyper(
                            response,
                            Some(admission),
                            4,
                            crate::http::ResponseFailureDiagnostics::new(false, false),
                            crate::http::ResponseTraceMeta::new(
                                trace,
                                Arc::from(HOST),
                                "GET",
                                path,
                                "",
                            ),
                        );
                        assert_eq!(response.status(), http::StatusCode::INTERNAL_SERVER_ERROR);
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
                assert_eq!(prior.identity, "Xml(BucketNotFound)");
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
            assert_eq!(
                converted.identity,
                if fault.binding_reason().is_some() {
                    "InvariantInternal"
                } else {
                    "ConversionInternal"
                }
            );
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
                (fault, ConversionFailure::Binding { reason }) => {
                    assert_eq!(Some(*reason), fault.binding_reason());
                }
                _ => panic!("wrong retained conversion source: {fault:?} {source:?}"),
            }
            assert_eq!(
                std::error::Error::source(source.as_ref()).is_some(),
                !matches!(fault, Fault::Unprimed) && fault.binding_reason().is_none()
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
async fn real_conversion_failures_retain_actual_and_prior_sources_until_final_flush() {
    conversion_owners_survive_transport(false).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn real_conversion_failures_retain_actual_and_prior_sources_until_transport_cancel() {
    conversion_owners_survive_transport(true).await;
}
