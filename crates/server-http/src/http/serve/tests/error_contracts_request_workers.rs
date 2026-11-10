// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[tokio::test(flavor = "multi_thread")]
async fn scoped_actual_request_worker_panics_retain_original_join_error_and_cleanup() {
    use crate::http::contracts::testing::{observe_host, RequestWorkerPoint as P};
    for point in [
        P::BufferedDispatch,
        P::Preparation,
        P::SinglePut,
        P::SessionStart,
        P::Append,
        P::Finalize,
    ] {
        for conditional in [false, true] {
            if conditional && point == P::BufferedDispatch {
                continue;
            }
            let tmp = test_util::tempdir();
            let mut frontend = setup_frontend(tmp.path());
            let host = format!("contract-request-worker-{point:?}-{conditional}");
            Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
            create_test_bucket(&frontend, "contract-bucket");
            if point == P::BufferedDispatch {
                put_test_object(&frontend, "contract-bucket", "key", b"original object");
            }
            let (tx, rx) = std::sync::mpsc::channel();
            let observer = observe_host(&host, move |event| {
                let join = event
                    .request_worker
                    .as_ref()
                    .expect("original join failure missing")
                    .upgrade()
                    .expect("join source released before observation");
                assert!(join.is_panic());
                let _ = tx.send(event);
            });
            let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
            observer.panic_next_request_worker(
                point,
                Box::new(ContractWorkerPanicProbe {
                    dropped: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                    finished: Some(dropped_tx),
                }),
            );
            let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
            let response = if point == P::BufferedDispatch {
                ContractWireResponse::from_wire(&send_raw_http_request(
                    &addr,
                    &contract_signed_get(&addr, &[]),
                    b"",
                ))
            } else {
                let durable = matches!(point, P::SessionStart | P::Append | P::Finalize);
                let payload = vec![
                    b'w';
                    if durable {
                        storage::INTERNAL_SEGMENT_SIZE + 17
                    } else {
                        37
                    }
                ];
                let conditions = if conditional {
                    vec![("if-none-match", "*")]
                } else {
                    vec![]
                };
                let signed =
                    sign_headers("PUT", "/contract-bucket/key", &addr, &payload, &conditions);
                let condition_header = if conditional {
                    "If-None-Match: *\r\n"
                } else {
                    ""
                };
                let request = format!("PUT /contract-bucket/key HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\n{condition_header}Content-Length: {}\r\nConnection: close\r\n\r\n", signed.authorization, signed.amz_date, signed.amz_content_sha256, payload.len());
                ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, &payload))
            };
            assert_eq!(response.status, 500, "{point:?}");
            let request_id = response.assert_xml_headers(&host, None);
            assert_eq!(response.body, format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InternalError</Code><Message>We encountered an internal error. Please try again.</Message><Resource>/contract-bucket/key</Resource><RequestId>{request_id}</RequestId></Error>"));
            dropped_rx.await.unwrap();
            let mut phases = Vec::new();
            while let Ok(event) = rx.try_recv() {
                assert_eq!(event.stage, "Worker");
                assert_eq!(event.channel, "OrdinaryXml");
                assert_eq!(
                    event.profile,
                    if point == P::BufferedDispatch {
                        "Get { conditional: false }".to_string()
                    } else {
                        format!("Put {{ conditional: {conditional}, body: Streaming }}")
                    }
                );
                assert!(event.request_worker.unwrap().upgrade().is_none());
                assert!(event.source.upgrade().is_none());
                phases.push(event.phase);
            }
            assert!(phases.contains(&"mapped"));
            assert_eq!(
                storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                    .unwrap(),
                0
            );
            drop(observer);
            let readback = ContractWireResponse::from_wire(&send_raw_http_request(
                &addr,
                &contract_signed_get(&addr, &[]),
                b"",
            ));
            if point == P::BufferedDispatch {
                assert_eq!(readback.body, "original object");
            } else {
                assert_eq!(readback.status, 404);
            }
        }
    }
}
