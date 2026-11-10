// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_confirmed_publication_returns_the_original_success_after_actual_apply_reply_failure(
) {
    use storage::test_support::{
        injected_retryable_convergence_failure, MetadataCommandApplyTestKind,
        StorageClusterMetadataCommandTestSupport,
    };
    for streaming in [false, true] {
        for conditional in [false, true] {
            let tmp = test_util::tempdir();
            let mut frontend = setup_frontend(tmp.path());
            let host = format!("contract-publication-{streaming}-{conditional}");
            Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
            create_test_bucket(&frontend, "contract-bucket");
            let bucket = storage::BucketName::try_from("contract-bucket".to_string()).unwrap();
            let key = storage::ObjectKey::try_from("key".to_string()).unwrap();
            let calls = Arc::new(AtomicUsize::new(0));
            let call_counter = Arc::clone(&calls);
            // Storage runs this callback only after the real primary has applied
            // this object's command. Lose that reply once: the exact command
            // owner, not a new conditional evaluation, must confirm the result.
            let hook = frontend
                .test_storage_cluster
                .test_install_after_object_metadata_command_primary_apply_hook(
                    &bucket,
                    &key,
                    Arc::new(move |kind| {
                        if kind == MetadataCommandApplyTestKind::CommitDirectPutObject
                            && call_counter.fetch_add(1, Ordering::SeqCst) == 0
                        {
                            return Err(injected_retryable_convergence_failure());
                        }
                        Ok(())
                    }),
                );
            let payload = vec![
                b'p';
                if streaming {
                    storage::INTERNAL_SEGMENT_SIZE + 17
                } else {
                    37
                }
            ];
            let path = "/contract-bucket/key";
            let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
            let response = if streaming {
                let condition = if conditional {
                    vec![("if-none-match", "*")]
                } else {
                    vec![]
                };
                let signed = sign_headers("PUT", path, &addr, &payload, &condition);
                let condition_header = if conditional {
                    "If-None-Match: *\r\n"
                } else {
                    ""
                };
                let request = format!("PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\n{condition_header}Content-Length: {}\r\nConnection: close\r\n\r\n", signed.authorization, signed.amz_date, signed.amz_content_sha256, payload.len());
                ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, &payload))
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
            assert_eq!(response.status, 200);
            assert!(response.body.is_empty());
            assert!(response.headers.contains_key("etag"));
            assert!(response.headers.contains_key("x-amz-request-id"));
            assert!(calls.load(Ordering::SeqCst) >= 1);
            drop(hook);
            assert_eq!(
                storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                    .unwrap(),
                0
            );
            let readback = ContractWireResponse::from_wire(&send_raw_http_request(
                &addr,
                &contract_signed_get(&addr, &[]),
                b"",
            ));
            assert_eq!(readback.status, 200);
            assert_eq!(readback.body.as_bytes(), payload);
        }
    }
}
