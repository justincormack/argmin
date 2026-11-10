// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn actual_dispatch_worker_join_source_survives_body_drop_until_flush_or_cancel() {
    use crate::http::contracts::{testing, DispatchReceipt};
    for cancel in [false, true] {
        for put in [false, true] {
            for conditional in [false, true] {
                if !put && conditional {
                    continue;
                }
                const HOST: &str = "lifetime-request-worker";
                let before = observability::metrics_snapshot().inflight_requests;
                let tmp = test_util::tempdir();
                let mut frontend = crate::http::tests::setup_frontend(tmp.path());
                frontend.host_id = Arc::from(HOST);
                let frontend = Arc::new(frontend);
                let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
                let registry = Arc::new(CommitRegistry::default());
                let (tx, rx) = mpsc::channel();
                let observer = testing::observe_host(HOST, move |event| {
                    let _ = tx.send(event);
                });
                // The actual Tokio blocking worker unwinds with the original
                // opaque panic payload; no mapped source/profile tuple is injected.
                observer.panic_next_request_worker(
                    testing::RequestWorkerPoint::BufferedDispatch,
                    Box::new("private request-worker panic"),
                );
                let (dropped_tx, dropped_rx) = oneshot::channel();
                let dropped_tx = Arc::new(Mutex::new(Some(dropped_tx)));
                let (blocked_tx, blocked_rx) = oneshot::channel();
                let state = Arc::new(Mutex::new(FlushGateState {
                    accepted: Vec::new(),
                    allowed: false,
                    blocked: Some(blocked_tx),
                    waiter: None,
                }));
                let method = if put { "PUT" } else { "GET" };
                let condition = if conditional {
                    "If-None-Match: *\r\n"
                } else {
                    ""
                };
                let raw = format!("{method} /contract-bucket/key HTTP/1.1\r\nHost: localhost\r\n{condition}Content-Length: 0\r\nConnection: close\r\n\r\n");
                let io = TokioIo::new(TrackedIo::new(
                    FlushGateIo {
                        request: bytes::Bytes::from(raw),
                        state: Arc::clone(&state),
                    },
                    Arc::clone(&registry),
                ));
                let service = {
                    let semaphore = Arc::clone(&semaphore);
                    hyper::service::service_fn(
                        move |request: http::Request<hyper::body::Incoming>| {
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
                                let mut request = crate::http::S3Request::from_hyper(
                                    parts,
                                    bytes,
                                    crate::http::TransportSecurity::InsecureHttp,
                                    0,
                                )
                                .unwrap()
                                .with_http_admission(admission.clone());
                                let receipt = Arc::new(DispatchReceipt::default());
                                request.dispatch_receipt = Some(Arc::clone(&receipt));
                                let trace = crate::http::new_request_trace_context();
                                let ids =
                                    crate::http::WireResponseIds::new(trace.request_id(), HOST);
                                let worker_ids = ids.clone();
                                let response = tokio::task::spawn_blocking(move || {
                                    frontend.handle_s3_request(&request, &worker_ids)
                                })
                                .await
                                .unwrap_or_else(|failure| receipt.worker_failed(failure, &ids));
                                let response = crate::http::s3_response_to_hyper(
                                    response,
                                    Some(admission),
                                    4,
                                    crate::http::ResponseFailureDiagnostics::new(false, false),
                                    crate::http::ResponseTraceMeta::new(
                                        trace,
                                        Arc::from(HOST),
                                        method,
                                        "/contract-bucket/key",
                                        "",
                                    ),
                                );
                                assert_eq!(
                                    response.status(),
                                    http::StatusCode::INTERNAL_SERVER_ERROR
                                );
                                slot.attach_response(response.body());
                                let dropped = dropped_tx.lock().unwrap().take();
                                Ok::<_, std::convert::Infallible>(response.map(|body| {
                                    BodyDropProbe {
                                        inner: Some(body),
                                        dropped,
                                    }
                                }))
                            }
                        },
                    )
                };
                let mut connection = tokio::spawn(async move {
                    hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, service)
                        .await
                });
                tokio::select! {
                    result = dropped_rx => result.unwrap(),
                    result = &mut connection => panic!("connection ended before final flush: {result:?}"),
                }
                blocked_rx.await.unwrap();
                let event = rx.try_recv().expect("real dispatcher/worker mapping");
                assert_eq!(event.stage, "Worker");
                assert_eq!(
                    event.profile,
                    if put {
                        format!("Put {{ conditional: {conditional}, body: Buffered }}")
                    } else {
                        "Get { conditional: false }".to_string()
                    }
                );
                assert_eq!(event.wire_status, 500);
                let original = event.request_worker.as_ref().unwrap();
                assert!(original.upgrade().unwrap().is_panic());
                assert!(event.source.upgrade().is_some());
                assert_eq!(semaphore.available_permits(), 0);
                assert_eq!(
                    observability::metrics_snapshot().inflight_requests,
                    before + 1
                );
                let raw = String::from_utf8(state.lock().unwrap().accepted.clone()).unwrap();
                assert_eq!(raw.matches("HTTP/1.1 ").count(), 1);
                assert!(raw.starts_with("HTTP/1.1 500 Internal Server Error\r\n"));
                assert!(!raw.contains("private request-worker panic"));
                if cancel {
                    connection.abort();
                    assert!(connection.await.unwrap_err().is_cancelled());
                } else {
                    let waiter = {
                        let mut state = state.lock().unwrap();
                        state.allowed = true;
                        state.waiter.take()
                    };
                    waiter.unwrap().wake();
                    connection.await.unwrap().unwrap();
                }
                assert!(original.upgrade().is_none());
                assert!(event.source.upgrade().is_none());
                assert_eq!(semaphore.available_permits(), 1);
                assert_eq!(observability::metrics_snapshot().inflight_requests, before);
            }
        }
    }
}
