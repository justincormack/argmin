// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[tokio::test(flavor = "multi_thread")]
async fn scoped_streaming_cors_worker_retains_admission_and_original_source_after_request_cancel() {
    const HOST: &str = "contract-cors-detached";
    let before = observability::metrics_snapshot().inflight_requests;
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_test_bucket(&frontend, "contract-bucket");
    configure_contract_cors(&frontend);
    let (tx, rx) = std::sync::mpsc::channel();
    let observer = crate::http::contracts::testing::observe_host(HOST, move |observation| {
        let _ = tx.send(observation);
    });
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
    observer.pause_next_cors_lookup(entered_tx, release_rx, finished_tx);
    let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
    let config = ServeConfig::default();
    let header_timeout = config.header_read_timeout;
    let state = Arc::new(ServerState {
        pool: vec![Arc::clone(&frontend)],
        host_id: Arc::from(HOST),
        counter: AtomicUsize::new(0),
        request_semaphore: Arc::clone(&semaphore),
        _request_admission_capacity_guard: observability::request_admission_capacity_guard(1),
        segment_buffer_pool: SegmentBufferPool::new(1),
        config,
        endpoint_kind: EndpointKind::S3Only,
    });
    let (mut client, server) = tokio::io::duplex(4096);
    let mut connection = tokio::spawn(async move {
        serve_connection(
            state,
            TokioIo::new(server),
            header_timeout,
            TransportSecurity::InsecureHttp,
            None,
            None,
        )
        .await;
    });
    let payload = b"rejected body";
    let mut signed = sign_headers(
        "PUT",
        "/contract-bucket/key",
        "localhost",
        payload,
        &[("origin", "https://example.com")],
    );
    let last = signed.authorization.pop().unwrap();
    signed
        .authorization
        .push(if last == '0' { '1' } else { '0' });
    let request = format!("PUT /contract-bucket/key HTTP/1.1\r\nHost: localhost\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nOrigin: https://example.com\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", signed.authorization, signed.amz_date, signed.amz_content_sha256, payload.len());
    tokio::io::AsyncWriteExt::write_all(&mut client, request.as_bytes())
        .await
        .unwrap();
    tokio::io::AsyncWriteExt::write_all(&mut client, payload)
        .await
        .unwrap();
    tokio::select! {
        result = entered_rx => result.expect("actual streaming CORS worker barrier"),
        result = &mut connection => panic!("connection ended before CORS lookup: {result:?}"),
    }
    let observation = rx
        .try_recv()
        .expect("actual streaming authentication failure before CORS enrichment");
    assert_eq!(
        observation.profile,
        "Put { conditional: false, body: Streaming }"
    );
    assert_eq!(observation.stage, "Authentication");
    assert_eq!(
        observation.identity,
        "Auth(SignatureMismatchWithDiagnostics)"
    );
    assert!(observation.source.upgrade().is_some());
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
    connection.abort();
    assert!(connection.await.unwrap_err().is_cancelled());
    assert_eq!(
        semaphore.available_permits(),
        0,
        "CORS worker still owns indivisible admission"
    );
    assert_eq!(
        observability::metrics_snapshot().inflight_requests,
        before + 1
    );
    assert!(
        observation.source.upgrade().is_some(),
        "original mapped source must survive cancelled request/conversion future"
    );
    release_tx.send(()).unwrap();
    finished_rx
        .await
        .expect("actual CORS lookup and owner drops complete");
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 1);
    assert_eq!(semaphore.available_permits(), 1);
    assert_eq!(observability::metrics_snapshot().inflight_requests, before);
    assert!(observation.source.upgrade().is_none());
    let mut wire = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut client, &mut wire)
        .await
        .unwrap();
    assert!(
        wire.is_empty(),
        "cancelled pre-handoff request must not deliver replacement XML"
    );
}
