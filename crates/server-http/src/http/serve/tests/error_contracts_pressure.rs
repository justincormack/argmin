// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

fn contract_buffered_put(path: &str, payload: &[u8], conditional: bool) -> S3Request {
    let condition = if conditional {
        vec![("if-none-match", "*")]
    } else {
        vec![]
    };
    contract_buffered_put_headers(path, payload, &condition)
}

fn contract_buffered_put_headers(path: &str, payload: &[u8], extra: &[(&str, &str)]) -> S3Request {
    let signed = sign_headers("PUT", path, "localhost", payload, extra);
    let mut headers = vec![
        ("host", "localhost"),
        ("authorization", &signed.authorization),
        ("x-amz-date", &signed.amz_date),
        ("x-amz-content-sha256", &signed.amz_content_sha256),
    ];
    headers.extend_from_slice(extra);
    S3Request::from_hyper(
        make_parts("PUT", path, &headers),
        bytes::Bytes::copy_from_slice(payload),
        TransportSecurity::Tls,
        0,
    )
    .unwrap()
}

async fn contract_collect_buffered_put(response: DispatchedResponse) -> ContractWireResponse {
    let response = crate::http::s3_response_to_hyper(
        response,
        None,
        4,
        crate::http::ResponseFailureDiagnostics::new(false, false),
    );
    let (parts, body) = response.into_parts();
    let body = http_body_util::BodyExt::collect(body)
        .await
        .unwrap()
        .to_bytes();
    ContractWireResponse {
        status: parts.status.as_u16(),
        headers: parts
            .headers
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_string(),
                    value.to_str().unwrap().to_string(),
                )
            })
            .collect(),
        body: String::from_utf8(body.to_vec()).unwrap(),
    }
}
fn assert_contract_retry_pressure_wire(mut response: ContractWireResponse, host: &str) {
    assert_eq!(response.status, 503);
    assert_eq!(response.headers.remove("retry-after").as_deref(), Some("1"));
    let request_id = response.assert_xml_headers(host, None);
    assert_eq!(response.body, format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message><Resource>/contract-bucket/key</Resource><RequestId>{request_id}</RequestId></Error>"));
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_buffered_put_actual_observation_retry_budget_is_503_with_and_without_condition() {
    use server_core::error::{ExecutionCause, UnconditionalCause};
    for conditional in [false, true] {
        let tmp = test_util::tempdir();
        let mut frontend = setup_frontend(tmp.path());
        let host = format!("contract-buffered-retry-{conditional}");
        Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
        create_test_bucket(&frontend, "contract-bucket");
        let fault = storage::test_support::fail_direct_put_snapshot_reads_with_contention(
            &frontend.test_storage_cluster,
        );
        let limit = frontend
            .test_storage_cluster
            .test_limit_direct_put_retry_work(
                storage::test_support::DirectPutRetryWorkTestPoint::Observation,
            );
        let (tx, rx) = std::sync::mpsc::channel();
        let _observer = crate::http::contracts::testing::observe_host(&host, move |event| {
            let _ = tx.send(event);
        });
        let request = contract_buffered_put(
            "/contract-bucket/key",
            b"must stay unpublished",
            conditional,
        );
        let response = frontend.handle_s3_request(request);
        let observation = rx
            .try_recv()
            .expect("real storage retry and cleanup reached dispatcher mapper");
        assert_eq!(
            observation.profile,
            format!("Put {{ conditional: {conditional}, body: Buffered }}")
        );
        assert_eq!(observation.stage, "Execution");
        assert_eq!(observation.identity, "ExecutionPressure");
        assert_eq!(observation.channel, "OrdinaryXml");
        assert_eq!(observation.wire_status, 503);
        {
            let source = observation
                .source
                .upgrade()
                .expect("original execution source");
            let server_core::error::ServerError::Execution(failure) = source.as_ref() else {
                panic!("lost execution cause");
            };
            assert_eq!(
                failure.cause(),
                ExecutionCause::Common(UnconditionalCause::Pressure)
            );
            assert_eq!(
                failure.storage_cause(),
                storage::StorageExecutionCause::Pressure(
                    storage::StoragePressureCause::RetryWorkExhausted
                )
            );
            assert_eq!(
                failure.publication_knowledge(),
                storage::PutPublicationKnowledge::PublicationExcluded
            );
            assert!(failure
                .diagnostic_cause_chain()
                .contains(">retry_observation>"));
        }
        assert_contract_retry_pressure_wire(contract_collect_buffered_put(response).await, &host);
        assert!(observation.source.upgrade().is_none());
        drop(fault);
        drop(limit);
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                .unwrap(),
            0
        );
        let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
        let raw = send_raw_http_request(&addr, &contract_signed_get(&addr, &[]), b"");
        assert_eq!(
            ContractWireResponse::from_wire(&raw).status,
            404,
            "retry-exhausted PUT must not publish"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_buffered_put_actual_pending_drain_retry_budget_is_503_after_owner_cleanup() {
    for conditional in [false, true] {
        let tmp = test_util::tempdir();
        let mut frontend = setup_frontend(tmp.path());
        let host = format!("contract-buffered-drain-retry-{conditional}");
        Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
        create_test_bucket(&frontend, "contract-bucket");
        let (snapshot_tx, snapshot_rx) = std::sync::mpsc::channel();
        let (snapshot_release, snapshot_wait) = std::sync::mpsc::channel::<()>();
        let snapshot_wait = Mutex::new(snapshot_wait);
        let first = std::sync::atomic::AtomicBool::new(true);
        let snapshot = storage::test_support::before_direct_put_snapshot_read_action(
            &frontend.test_storage_cluster,
            Arc::new(move || {
                if first.swap(false, Ordering::SeqCst) {
                    snapshot_tx.send(()).unwrap();
                    let _ = snapshot_wait.lock().unwrap().recv();
                }
            }),
        );
        let (drain_tx, drain_rx) = std::sync::mpsc::channel();
        let (drain_release, drain_wait) = std::sync::mpsc::channel::<()>();
        let drain_wait = Mutex::new(drain_wait);
        let limit = frontend
            .test_storage_cluster
            .test_limit_direct_put_retry_work_with_action(
                storage::test_support::DirectPutRetryWorkTestPoint::PendingDrain,
                Arc::new(move || {
                    drain_tx.send(()).unwrap();
                    let _ = drain_wait.lock().unwrap().recv();
                }),
            );
        let (tx, rx) = std::sync::mpsc::channel();
        let _observer = crate::http::contracts::testing::observe_host(&host, move |event| {
            let _ = tx.send(event);
        });
        let request = contract_buffered_put(
            "/contract-bucket/key",
            b"must stay unpublished",
            conditional,
        );
        let worker_frontend = Arc::clone(&frontend);
        let worker =
            tokio::task::spawn_blocking(move || worker_frontend.handle_s3_request(request));
        snapshot_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("contender prepared its real payload before winner publication");
        let held = storage::test_support::hold_direct_put_terminal_cleanup(
            &frontend.test_storage_cluster,
            storage::BucketName::try_from("contract-bucket".to_string()).unwrap(),
            storage::ObjectKey::try_from("winner".to_string()).unwrap(),
        );
        let winner = contract_buffered_put(
            "/contract-bucket/winner",
            b"winner remains committed",
            false,
        );
        assert_eq!(frontend.handle_s3_request(winner).status_code, 200);
        drop(snapshot_release);
        drain_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("actual deferred contender drain reached retry-work boundary");
        // The contender holds the real unclassified deferred-drain observation.
        // Settle only the winner; its own cleanup must now finish successfully.
        held.settle().unwrap();
        drop(drain_release);
        let response = worker.await.unwrap();
        let observation = rx
            .try_recv()
            .expect("actual pending-drain retry mapped at execution owner");
        assert_eq!(
            observation.profile,
            format!("Put {{ conditional: {conditional}, body: Buffered }}")
        );
        assert_eq!(observation.stage, "Execution");
        assert_eq!(observation.identity, "ExecutionPressure");
        {
            let source = observation
                .source
                .upgrade()
                .expect("retained execution source");
            let server_core::error::ServerError::Execution(failure) = source.as_ref() else {
                panic!("lost pending-drain execution source");
            };
            assert_eq!(
                failure.storage_cause(),
                storage::StorageExecutionCause::Pressure(
                    storage::StoragePressureCause::RetryWorkExhausted
                )
            );
            assert_eq!(
                failure.publication_knowledge(),
                storage::PutPublicationKnowledge::PublicationExcluded
            );
            assert!(failure
                .diagnostic_cause_chain()
                .contains(">retry_observation>"));
        }
        assert_contract_retry_pressure_wire(contract_collect_buffered_put(response).await, &host);
        assert!(observation.source.upgrade().is_none());
        drop(snapshot);
        drop(limit);
        let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
        let raw = send_raw_http_request(&addr, &contract_signed_get(&addr, &[]), b"");
        assert_eq!(ContractWireResponse::from_wire(&raw).status, 404);
        let path = "/contract-bucket/winner";
        let signed = sign_headers("GET", path, &addr, b"", &[]);
        let request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nConnection: close\r\n\r\n", signed.authorization, signed.amz_date, signed.amz_content_sha256);
        let raw = send_raw_http_request(&addr, &request, b"");
        let winner = ContractWireResponse::from_wire(&raw);
        assert_eq!(winner.status, 200);
        assert_eq!(winner.body, "winner remains committed");
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                .unwrap(),
            0
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_remote_metadata_lock_expiry_is_pressure() {
    let tmp = test_util::tempdir();
    let cluster = storage::test_support::TestUnixPutCluster::new(tmp.path());
    let mut frontend = setup_frontend_with_storage_handle(cluster.route_handle());
    let host = "contract-remote-lock";
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host);
    create_test_bucket(&frontend, "contract-bucket");
    let (tx, rx) = std::sync::mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(host, move |event| {
        let source = event.source.upgrade().unwrap();
        let _ = tx.send((event, source));
    });
    let path = "/contract-bucket/key";
    let lock = cluster.hold_metadata_lock();
    let put = contract_buffered_put(path, b"must stay unpublished", true);
    let response = contract_collect_buffered_put(frontend.handle_s3_request(put)).await;
    drop(lock);
    let (event, source) = rx.try_recv().unwrap();
    assert_eq!(event.identity, "ExecutionPressure", "{source:?}");
    let server_core::error::ServerError::Execution(failure) = source.as_ref() else {
        panic!("lost remote lock expiry: {source:?}");
    };
    assert_eq!(
        failure.storage_cause(),
        storage::StorageExecutionCause::Pressure(storage::StoragePressureCause::Deadline)
    );
    assert_eq!(
        failure.publication_knowledge(),
        storage::PutPublicationKnowledge::Unspecified
    );
    assert_contract_retry_pressure_wire(response, host);
    let again = contract_buffered_put(path, b"winner", true);
    assert_eq!(frontend.handle_s3_request(again).status_code(), 200);
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_remote_retry_budget_exhaustion_keeps_owner_evidence() {
    use storage::test_support::{DirectPutRetryWorkTestPoint, PutWorkflowTestPoint};
    let tmp = test_util::tempdir();
    let cluster = Arc::new(storage::test_support::TestUnixPutCluster::new(tmp.path()));
    let mut frontend = setup_frontend_with_storage_handle(cluster.route_handle());
    let host = "contract-remote-budget";
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host);
    create_test_bucket(&frontend, "contract-bucket");
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let (tx, rx) = std::sync::mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(host, move |event| {
        if event.profile.starts_with("Put ") {
            let source = event.source.upgrade().unwrap();
            let _ = tx.send((event, source));
        }
    });
    let path = "/contract-bucket/key";
    for streaming in [false, true] {
        let exhausted = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&exhausted);
        let response = if streaming {
            let _limit = frontend.test_storage_cluster.test_put_workflow_action(
                PutWorkflowTestPoint::StreamSnapshotLoaded,
                Arc::new(move || {
                    count.fetch_add(1, Ordering::SeqCst);
                    true
                }),
            );
            contract_stream_pressure_put(&addr, true).await
        } else {
            // Block installation after snapshot validation. Release the lock
            // only when the owner retries, so caller cleanup can proceed.
            let held = Arc::new(Mutex::new(None));
            let holder = Arc::clone(&held);
            let node = Arc::clone(&cluster);
            let _block = frontend.test_storage_cluster.test_put_workflow_action(
                PutWorkflowTestPoint::DirectBeforeBuild,
                Arc::new(move || {
                    let mut lock = holder.lock().unwrap();
                    assert!(lock.is_none());
                    *lock = Some(node.hold_metadata_lock());
                    false
                }),
            );
            let _limit = frontend
                .test_storage_cluster
                .test_limit_direct_put_retry_work_with_action(
                    DirectPutRetryWorkTestPoint::PendingInstall,
                    Arc::new(move || {
                        drop(
                            held.lock()
                                .unwrap()
                                .take()
                                .expect("lock held during install"),
                        );
                        count.fetch_add(1, Ordering::SeqCst);
                    }),
                );
            let request = contract_buffered_put(path, b"must stay unpublished", true);
            contract_collect_buffered_put(frontend.handle_s3_request(request)).await
        };
        let (event, source) = rx.try_recv().unwrap();
        assert_eq!(event.identity, "ExecutionPressure", "{source:?}");
        assert_eq!(exhausted.load(Ordering::SeqCst), 1);
        let server_core::error::ServerError::Execution(failure) = source.as_ref() else {
            panic!("lost remote retry failure: {source:?}");
        };
        assert_eq!(
            failure.storage_cause(),
            storage::StorageExecutionCause::Pressure(
                storage::StoragePressureCause::RetryWorkExhausted
            )
        );
        assert_eq!(
            failure.publication_knowledge(),
            storage::PutPublicationKnowledge::PublicationExcluded
        );
        assert_contract_retry_pressure_wire(response, host);
        assert_eq!(cluster.stream_upload_session_count(), 0);
        let read = send_raw_http_request(&addr, &contract_signed_get(&addr, &[]), b"");
        assert_eq!(ContractWireResponse::from_wire(&read).status, 404);
    }
    let again = contract_buffered_put(path, b"winner", true);
    assert_eq!(frontend.handle_s3_request(again).status_code(), 200);
}
