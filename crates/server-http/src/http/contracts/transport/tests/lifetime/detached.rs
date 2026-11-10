// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn real_get_cancel_retains_admission_until_detached_synchronous_reader_exits() {
    use crate::http::contracts::testing::{observe_host, OutgoingAction};
    const HOST: &str = "lifetime-detached-reader";
    let before = observability::metrics_snapshot().inflight_requests;
    let tmp = test_util::tempdir();
    let mut frontend = crate::http::tests::setup_frontend(tmp.path());
    frontend.host_id = Arc::from(HOST);
    let payload = b"authenticated prefix and detached synchronous read";
    let signed = crate::http::tests::setup_scoped_worker_object(&frontend, payload);
    let epoch = signed.request_epoch_seconds;
    let mut raw_request = format!("GET {} HTTP/1.1\r\n", signed.uri);
    for (name, value) in &signed.headers {
        raw_request.push_str(&format!("{name}: {}\r\n", value.to_str().unwrap()));
    }
    raw_request.push_str("Connection: close\r\n\r\n");
    let frontend = Arc::new(frontend);
    let (observed_tx, observed_rx) = mpsc::channel();
    let observer = observe_host(HOST, move |observation| {
        let _ = observed_tx.send(observation);
    });
    let (entered_tx, entered_rx) = oneshot::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let (finished_tx, finished_rx) = oneshot::channel();
    observer.control_next_outgoing_read(
        OutgoingAction::Pause {
            entered: entered_tx,
            release: release_rx,
        },
        finished_tx,
    );
    let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
    let registry = Arc::new(CommitRegistry::default());
    let (dropped_tx, dropped_rx) = oneshot::channel();
    let dropped_tx = Arc::new(Mutex::new(Some(dropped_tx)));
    let state = Arc::new(Mutex::new(FlushGateState {
        accepted: Vec::with_capacity(16 * 1024),
        allowed: true,
        blocked: None,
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
                let ids = crate::http::WireResponseIds::new(trace.request_id(), HOST);
                let response = frontend.handle_s3_request(&request, &ids);
                assert_eq!(response.status_code, 200);
                let response = crate::http::contracts::prime(response, 4, &ids);
                assert_eq!(response.status_code, 200);
                let response = crate::http::s3_response_to_hyper(
                    response,
                    Some(admission),
                    4,
                    crate::http::ResponseFailureDiagnostics::new(false, false),
                    crate::http::ResponseTraceMeta::new(
                        trace,
                        Arc::from(HOST),
                        "GET",
                        "/contract-bucket/key",
                        "",
                    ),
                );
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
        result = entered_rx => result.expect("worker paused inside its synchronous read boundary"),
        result = &mut connection => panic!("connection ended before the detached-reader barrier: {result:?}; wire={}", String::from_utf8_lossy(&state.lock().unwrap().accepted)),
    }
    let raw = state.lock().unwrap().accepted.clone();
    let delimiter = raw
        .windows(4)
        .position(|bytes| bytes == b"\r\n\r\n")
        .unwrap()
        + 4;
    assert!(raw.starts_with(b"HTTP/1.1 200 OK\r\n"));
    let prefix = &raw[delimiter..];
    assert!(!prefix.is_empty() && prefix.len() < payload.len());
    assert_eq!(prefix, &payload[..prefix.len()]);
    connection.abort();
    assert!(connection.await.unwrap_err().is_cancelled());
    dropped_rx
        .await
        .expect("Hyper body dropped after cancellation");
    assert_eq!(
        semaphore.available_permits(),
        0,
        "detached synchronous work still owns admission"
    );
    assert_eq!(
        observability::metrics_snapshot().inflight_requests,
        before + 1
    );
    release_tx.send(()).unwrap();
    finished_rx
        .await
        .expect("reader exits only after its actual synchronous work and owner drops");
    assert_eq!(semaphore.available_permits(), 1);
    assert_eq!(observability::metrics_snapshot().inflight_requests, before);
    assert!(
        matches!(observed_rx.try_recv(), Err(mpsc::TryRecvError::Empty)),
        "intentional cancellation must not mint a missing-terminal or read-failure envelope"
    );
}
