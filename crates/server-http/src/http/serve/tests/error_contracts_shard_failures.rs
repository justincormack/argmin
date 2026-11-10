// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_physical_shard_capacity_route_and_internal_failures_keep_semantics() {
    use storage::test_support as support;
    for streaming in [false, true] {
        for conditional in [false, true] {
            for fault in ["capacity", "route", "internal"] {
                let tmp = test_util::tempdir();
                let mut frontend = setup_frontend(tmp.path());
                let host = format!("contract-shard-{streaming}-{conditional}-{fault}");
                Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
                create_test_bucket(&frontend, "contract-bucket");
                let hook = support::install_payload_shard_write_attempt_hook(
                    &frontend.test_storage_cluster,
                    Arc::new(move |_| {
                        Err(match fault {
                            "capacity" => support::payload_shard_write_capacity_failure(),
                            "route" => support::payload_shard_write_retryable_convergence_failure(),
                            "internal" => support::payload_shard_write_internal_failure(),
                            _ => unreachable!(),
                        })
                    }),
                );
                let (tx, rx) = std::sync::mpsc::channel();
                let observer = crate::http::contracts::testing::observe_host(&host, move |event| {
                    let source = event.source.upgrade().unwrap();
                    let (cause, publication) = match source.as_ref() {
                        server_core::error::ServerError::Execution(failure) => (failure.storage_cause(), failure.publication_knowledge()),
                        server_core::error::ServerError::StreamUpload(failure) => (failure.execution_cause(), failure.publication_knowledge()),
                        _ => panic!("lost actual shard producer failure: profile={} stage={} source={} diagnostic={}", event.profile, event.stage, source.s3_error_code(), source.diagnostic_cause_chain()),
                    };
                    let _ = tx.send((cause, publication, source.diagnostic_cause_chain(), event));
                });
                let released = observer.next_mapped_release();
                let payload = vec![
                    b'f';
                    if streaming {
                        storage::INTERNAL_SEGMENT_SIZE + 17
                    } else {
                        37
                    }
                ];
                let path = "/contract-bucket/key";
                let response = if streaming {
                    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
                    let conditions = if conditional {
                        vec![("if-none-match", "*")]
                    } else {
                        vec![]
                    };
                    let signed = sign_headers("PUT", path, &addr, &payload, &conditions);
                    let condition = if conditional {
                        "If-None-Match: *\r\n"
                    } else {
                        ""
                    };
                    let request = format!("PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\n{condition}Content-Length: {}\r\nConnection: close\r\n\r\n", signed.authorization, signed.amz_date, signed.amz_content_sha256, payload.len());
                    ContractWireResponse::from_wire(&send_raw_http_request(
                        &addr, &request, &payload,
                    ))
                } else {
                    let request = contract_buffered_put(path, &payload, conditional);
                    let trace = crate::http::new_request_trace_context();
                    let ids = WireResponseIds::new(trace.request_id(), host.as_str());
                    contract_collect_buffered_put(
                        frontend.handle_s3_request(&request, &ids),
                        trace,
                        &host,
                    )
                    .await
                };
                let (cause, publication, diagnostic, event) = rx
                    .try_recv()
                    .expect("physical shard failure reached central mapper");
                assert_eq!(event.stage, "Execution");
                assert_eq!(
                    event.profile,
                    format!(
                        "Put {{ conditional: {conditional}, body: {} }}",
                        if streaming { "Streaming" } else { "Buffered" }
                    )
                );
                assert_eq!(publication, storage::PutPublicationKnowledge::Unspecified);
                assert!(
                    diagnostic.contains(match fault {
                        "capacity" => "resource_exhausted",
                        // Existing bounded diagnostics group expired routes as
                        // topology; that category is not pressure authority.
                        "route" => "topology_failure",
                        "internal" => "io_failure",
                        _ => unreachable!(),
                    }),
                    "actual producer diagnostic lost: {diagnostic}"
                );
                if fault == "internal" {
                    assert_eq!(cause, storage::StorageExecutionCause::Unclassified);
                    assert_eq!(response.status, 500);
                    let request_id = response.assert_xml_headers(&host, None);
                    assert_eq!(response.body, format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InternalError</Code><Message>We encountered an internal error. Please try again.</Message><Resource>{path}</Resource><RequestId>{request_id}</RequestId></Error>"));
                } else {
                    assert_eq!(
                        cause,
                        storage::StorageExecutionCause::Pressure(if fault == "capacity" {
                            storage::StoragePressureCause::Capacity
                        } else {
                            storage::StoragePressureCause::RouteUnavailable
                        })
                    );
                    assert_contract_retry_pressure_wire(response, &host);
                }
                let attempts = hook.finish();
                assert!(
                    attempts.count() > 0,
                    "must reach actual physical write producer"
                );
                assert!(
                    attempts.all_absent().unwrap(),
                    "failed upload left shard rows/files"
                );
                assert_eq!(
                    support::stream_upload_session_count(&frontend.test_storage_cluster).unwrap(),
                    0
                );
                released.await.unwrap();
                assert!(event.source.upgrade().is_none());
                drop(observer);
            }
        }
    }
}
