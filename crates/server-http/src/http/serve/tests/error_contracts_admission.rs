// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[tokio::test(flavor = "multi_thread")]
async fn actual_admission_capacity_rejects_put_before_profile_selection_without_inventing_conditional_authority(
) {
    for conditional in [false, true] {
        for chunked in [false, true] {
            let tmp = test_util::tempdir();
            let mut frontend = setup_frontend(tmp.path());
            let host = format!("contract-admission-{conditional}-{chunked}");
            Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
            create_test_bucket(&frontend, "contract-bucket");
            let (tx, rx) = std::sync::mpsc::channel();
            let _observer = crate::http::contracts::testing::observe_host(&host, move |event| {
                let _ = tx.send(event);
            });
            // Real exhausted HTTP admission, not a synthetic operation failure.
            // No operation/body-mode profile exists until this owner admits work.
            let config = ServeConfig {
                request_wait_timeout: Duration::from_millis(20),
                local_debug_endpoint: true,
                ..ServeConfig::default()
            };
            let (addr, _server) =
                start_test_server_with_config(Arc::clone(&frontend), config, 0).await;
            let extras = if conditional {
                vec![("if-none-match", "*")]
            } else {
                vec![]
            };
            let signed = sign_headers("PUT", "/contract-bucket/key", &addr, b"", &extras);
            let condition = if conditional {
                "If-None-Match: *\r\n"
            } else {
                ""
            };
            let framing = if chunked {
                "Transfer-Encoding: chunked\r\n"
            } else {
                "Content-Length: 0\r\n"
            };
            let request = format!("PUT /contract-bucket/key HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\n{condition}{framing}Connection: close\r\n\r\n", signed.authorization, signed.amz_date, signed.amz_content_sha256);
            let body: &[u8] = if chunked { b"0\r\n\r\n" } else { b"" };
            let raw = send_raw_http_request_until_transport_end(&addr, &request, body);
            let mut response = ContractWireResponse::from_wire(std::str::from_utf8(&raw).unwrap());
            assert_eq!(response.status, 503);
            assert_eq!(response.headers.remove("retry-after").as_deref(), Some("1"));
            let request_id = response.assert_xml_headers(&host, None);
            assert_eq!(response.body, format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message><Resource></Resource><RequestId>{request_id}</RequestId></Error>"));
            let scrape = format!("GET /__argmin/debug/metrics HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
            let raw_metrics = send_raw_http_request_until_transport_end(&addr, &scrape, &[]);
            let metrics = std::str::from_utf8(&raw_metrics).unwrap();
            assert!(metrics.lines().any(|line| line == r#"http_admission_total{method="PUT",event="timed_out"} 1"#));
            assert!(metrics.lines().any(|line| line == r#"http_admission_total{method="GET",event="admitted"} 0"#));
            assert!(metrics.lines().any(|line| line == "http_admission_budget_us 20000"));
            assert!(metrics.lines().any(|line| line == r#"http_admission_waiting{method="PUT"} 0"#));
            let event = rx
                .try_recv()
                .expect("actual admission owner selected pressure");
            assert_eq!(event.profile, "Protocol");
            assert_eq!(event.stage, "Admission");
            assert_eq!(event.identity, "Xml(ProtocolAdmissionPressure)");
            assert_eq!(event.channel, "OrdinaryXml");
            assert_eq!(
                event.admission_failure,
                Some("admission_wait_budget_exhausted")
            );
            assert_eq!(event.wire_status, 503);
            assert!(event.source.upgrade().is_none());
            assert_eq!(
                storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                    .unwrap(),
                0
            );
        }
    }
}
