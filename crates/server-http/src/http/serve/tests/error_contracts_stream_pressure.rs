// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

async fn contract_stream_pressure_put(addr: &str, conditional: bool) -> ContractWireResponse {
    // Require durable stream staging/finalization, not small-body direct PUT.
    let payload = vec![b'p'; storage::INTERNAL_SEGMENT_SIZE + 17];
    let extras = if conditional {
        vec![("if-none-match", "*")]
    } else {
        vec![]
    };
    let signed = sign_headers("PUT", "/contract-bucket/key", addr, &payload, &extras);
    let condition = if conditional {
        "If-None-Match: *\r\n"
    } else {
        ""
    };
    let request = format!("PUT /contract-bucket/key HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\n{condition}Content-Length: {}\r\nConnection: close\r\n\r\n", signed.authorization, signed.amz_date, signed.amz_content_sha256, payload.len());
    let request_addr = addr.to_owned();
    let raw = tokio::task::spawn_blocking(move || {
        send_raw_http_request_until_transport_end(&request_addr, &request, &payload)
    })
    .await
    .unwrap();
    ContractWireResponse::from_wire(std::str::from_utf8(&raw).unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_stream_put_unrelated_retry_work_remains_503_for_both_conditional_profiles() {
    use server_core::error::{ExecutionCause, UnconditionalCause};
    for conditional in [false, true] {
        let tmp = test_util::tempdir();
        let mut frontend = setup_frontend(tmp.path());
        let host = format!("contract-stream-pressure-{conditional}");
        Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
        create_test_bucket(&frontend, "contract-bucket");
        let snapshots = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&snapshots);
        let limit = frontend.test_storage_cluster.test_put_workflow_action(
            storage::test_support::PutWorkflowTestPoint::StreamSnapshotLoaded,
            Arc::new(move || {
                count.fetch_add(1, Ordering::SeqCst);
                true
            }),
        );
        let (tx, rx) = std::sync::mpsc::channel();
        let _observer = crate::http::contracts::testing::observe_host(&host, move |event| {
            if !event.profile.starts_with("Put ") {
                return;
            }
            let facts = {
                let source = event.source.upgrade().unwrap();
                let server_core::error::ServerError::Execution(failure) = source.as_ref() else {
                    panic!("lost stream pressure source");
                };
                (
                    failure.cause(),
                    failure.storage_cause(),
                    failure.publication_knowledge(),
                )
            };
            let _ = tx.send((event, facts));
        });
        let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
        let response = contract_stream_pressure_put(&addr, conditional).await;
        assert_contract_retry_pressure_wire(response, &host);
        let (event, (cause, storage_cause, publication)) = rx
            .try_recv()
            .expect("real finalization work-budget producer");
        assert_eq!(
            event.profile,
            format!("Put {{ conditional: {conditional}, body: Streaming }}")
        );
        assert_eq!(event.stage, "Execution");
        assert_eq!(event.identity, "ExecutionPressure");
        assert_eq!(event.channel, "OrdinaryXml");
        assert_eq!(cause, ExecutionCause::Common(UnconditionalCause::Pressure));
        assert_eq!(
            storage_cause,
            storage::StorageExecutionCause::Pressure(
                storage::StoragePressureCause::RetryWorkExhausted
            )
        );
        assert_eq!(
            publication,
            storage::PutPublicationKnowledge::PublicationExcluded
        );
        assert_eq!(
            snapshots.load(Ordering::SeqCst),
            1,
            "no competing subject mutation is required for pressure"
        );
        assert!(event.source.upgrade().is_none());
        drop(limit);
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                .unwrap(),
            0
        );
        let raw = send_raw_http_request(&addr, &contract_signed_get(&addr, &[]), b"");
        assert_eq!(
            ContractWireResponse::from_wire(&raw).status,
            404,
            "failed finalization cannot publish its staged payload"
        );
    }
}
