// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[tokio::test(flavor = "multi_thread")]
async fn scoped_cancelled_preparation_retains_indivisible_admission_until_actual_worker_exit() {
    const HOST: &str = "contract-preparation-detached";
    let before = observability::metrics_snapshot().inflight_requests;
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_test_bucket(&frontend, "contract-bucket");
    let (mapped_tx, mapped_rx) = std::sync::mpsc::channel();
    let observer = crate::http::contracts::testing::observe_host(HOST, move |observation| {
        let _ = mapped_tx.send(observation);
    });
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    observer.pause_next_preparation(entered_tx, release_rx);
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
    let payload = b"never sent to the cancelled request";
    let signed = sign_headers("PUT", "/contract-bucket/key", "localhost", payload, &[]);
    let request = format!("PUT /contract-bucket/key HTTP/1.1\r\nHost: localhost\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", signed.authorization, signed.amz_date, signed.amz_content_sha256, payload.len());
    tokio::io::AsyncWriteExt::write_all(&mut client, request.as_bytes())
        .await
        .unwrap();
    tokio::select! {
        result = entered_rx => result.expect("actual preparation owns admitted route and cleanup before authorization"),
        result = &mut connection => panic!("connection ended before preparation: {result:?}"),
    }
    connection.abort();
    assert!(connection.await.unwrap_err().is_cancelled());
    assert_eq!(
        semaphore.available_permits(),
        0,
        "detached synchronous preparation still owns admission"
    );
    assert_eq!(
        observability::metrics_snapshot().inflight_requests,
        before + 1
    );
    assert!(
        mapped_rx.try_recv().is_err(),
        "cancellation is not an invented worker failure"
    );
    release_tx.send(()).unwrap();
    // The real semaphore wake synchronizes with final owner destruction, not
    // a timing poll or an observer that keeps the request/contract alive.
    let permit = tokio::time::timeout(Duration::from_secs(10), semaphore.acquire())
        .await
        .expect("actual detached worker and task-result owners must exit")
        .unwrap();
    assert_eq!(observability::metrics_snapshot().inflight_requests, before);
    assert_eq!(
        storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster).unwrap(),
        0
    );
    assert!(mapped_rx.try_recv().is_err());
    drop(permit);
    assert_eq!(semaphore.available_permits(), 1);
    let mut wire = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut client, &mut wire)
        .await
        .unwrap();
    assert!(
        wire.is_empty(),
        "cancelled pre-handoff preparation cannot deliver a response"
    );
}
