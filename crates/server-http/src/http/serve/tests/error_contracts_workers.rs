// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

struct ContractWorkerPanicProbe {
    dropped: Arc<std::sync::atomic::AtomicBool>,
    finished: Option<tokio::sync::oneshot::Sender<()>>,
}
impl Drop for ContractWorkerPanicProbe {
    fn drop(&mut self) {
        self.dropped
            .store(true, std::sync::atomic::Ordering::Release);
        if let Some(finished) = self.finished.take() {
            let _ = finished.send(());
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_real_response_worker_panic_aborts_after_payload_and_retains_original_until_transport_cancel(
) {
    use crate::http::contracts::testing::{observe_host, OutgoingAction};
    const HOST_ID: &str = "contract-worker-panic";
    let payload = b"authenticated partial payload then abort";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST_ID);
    create_test_bucket(&frontend, "contract-bucket");
    put_test_object(&frontend, "contract-bucket", "key", payload);
    let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let observed_drop = Arc::clone(&dropped);
    let (tx, rx) = std::sync::mpsc::channel();
    let observer = observe_host(HOST_ID, move |observation| {
        let source_alive = observation.source.upgrade().is_some();
        let original_panic_alive = !observed_drop.load(std::sync::atomic::Ordering::Acquire);
        let _ = tx.send((
            observation,
            observability::current_context(),
            source_alive,
            original_panic_alive,
        ));
    });
    let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
    let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
    observer.control_next_outgoing_read(
        OutgoingAction::Panic(Box::new(ContractWorkerPanicProbe {
            dropped,
            finished: Some(dropped_tx),
        })),
        finished_tx,
    );
    let config = ServeConfig {
        stream_read_chunk_size: 4,
        ..ServeConfig::default()
    };
    let (addr, _server) = start_test_server_with_config(Arc::clone(&frontend), config, 1).await;
    let raw = send_raw_http_request(&addr, &contract_signed_get(&addr, &[]), b"");
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
    let request_id = head
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("x-amz-request-id"))
        .expect("GET response request ID")
        .1
        .trim();
    assert!(head
        .to_ascii_lowercase()
        .contains(&format!("content-length: {}\r\n", payload.len())));
    assert!(
        !body.is_empty(),
        "must prove actual partial payload delivery"
    );
    assert!(
        body.len() < payload.len(),
        "worker panic must not become successful EOF"
    );
    assert_eq!(body.as_bytes(), &payload[..body.len()]);
    assert_eq!(raw.matches("HTTP/1.1 ").count(), 1);
    assert!(!raw.contains("<Error>"));
    assert!(!raw.contains("InternalError"));
    finished_rx.await.unwrap();
    dropped_rx.await.unwrap();
    let start = observability::flight_recorder_snapshot()
        .into_iter()
        .find(|event| event.event == "request_start" && event.request_id == request_id)
        .expect("request trace at GET intake");
    let mut phases = Vec::new();
    while let Ok((observation, trace, source_alive, original_panic_alive)) = rx.try_recv() {
        let trace = trace.unwrap_or_else(|| panic!("missing GET trace at {}", observation.phase));
        assert_eq!(trace.request_id(), request_id, "{}", observation.phase);
        assert_eq!(trace.trace_id(), start.trace_id, "{}", observation.phase);
        assert_eq!(observation.profile, "Get { conditional: false }");
        assert_eq!(observation.stage, "CommittedBody");
        assert_eq!(observation.identity, "CommittedWorkerFailure");
        assert_eq!(observation.channel, "AbortStream");
        assert_eq!(observation.wire_status, 200);
        assert_eq!(observation.source_code, "InternalError");
        assert!(
            source_alive,
            "original diagnostic source lost at {}",
            observation.phase
        );
        assert!(
            original_panic_alive,
            "original opaque panic lost at {}",
            observation.phase
        );
        assert!(
            observation.source.upgrade().is_none(),
            "source retained after all transport and worker owners terminated"
        );
        phases.push(observation.phase);
    }
    assert_eq!(phases, ["mapped", "body_aborted", "transport_cancelled"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_real_response_worker_verified_eof_is_success_not_worker_disappearance() {
    use crate::http::contracts::testing::{observe_host, OutgoingAction};
    const HOST_ID: &str = "contract-worker-eof";
    let payload = b"authenticated complete payload and verified EOF";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST_ID);
    create_test_bucket(&frontend, "contract-bucket");
    put_test_object(&frontend, "contract-bucket", "key", payload);
    let (tx, rx) = std::sync::mpsc::channel();
    let observer = observe_host(HOST_ID, move |observation| {
        let _ = tx.send(observation);
    });
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
    observer.control_next_outgoing_read(
        OutgoingAction::Pause {
            entered: entered_tx,
            release: release_rx,
        },
        finished_tx,
    );
    release_tx.send(()).unwrap();
    let config = ServeConfig {
        stream_read_chunk_size: 4,
        ..ServeConfig::default()
    };
    let (addr, _server) = start_test_server_with_config(Arc::clone(&frontend), config, 1).await;
    let raw = send_raw_http_request(&addr, &contract_signed_get(&addr, &[]), b"");
    let response = ContractWireResponse::from_wire(&raw);
    assert_eq!(response.status, 200);
    assert_eq!(response.body.as_bytes(), payload);
    entered_rx.await.unwrap();
    finished_rx.await.unwrap();
    assert!(
        matches!(rx.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty)),
        "successful EOF must never mint an abort envelope"
    );
}
