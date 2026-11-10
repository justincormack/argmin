// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

fn contract_signed_get(addr: &str, extra: &[(&str, &str)]) -> String {
    let signed = sign_headers("GET", "/contract-bucket/key", addr, b"", extra);
    let extra: String = extra
        .iter()
        .map(|(name, value)| format!("{name}: {value}\r\n"))
        .collect();
    format!("GET /contract-bucket/key HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\n{extra}Connection: close\r\n\r\n", signed.authorization, signed.amz_date, signed.amz_content_sha256)
}

fn contract_buffered_failed_get(frontend: &HttpFrontend, host_id: &str) -> S3Response {
    let signed = sign_headers(
        "GET",
        "/contract-bucket/key",
        "localhost",
        b"",
        &[("if-match", "\"wrong-etag\"")],
    );
    let request = make_s3req(
        "GET",
        "/contract-bucket/key",
        &[
            ("host", "localhost"),
            ("authorization", &signed.authorization),
            ("x-amz-date", &signed.amz_date),
            ("x-amz-content-sha256", &signed.amz_content_sha256),
            ("if-match", "\"wrong-etag\""),
        ],
    );
    frontend.handle_s3_request(
        &request,
        &WireResponseIds::new("buffered-condition-request", host_id),
    )
}

fn assert_contract_opaque_invariant(response: &ContractWireResponse, host_id: &str) {
    assert_eq!(response.status, 500);
    let request_id = response.assert_xml_headers(host_id, None);
    assert_eq!(
        response.body,
        format!(
            concat!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InternalError</Code>",
        "<Message>We encountered an internal error. Please try again.</Message>",
        "<Resource>/contract-bucket/key</Resource><RequestId>{request_id}</RequestId></Error>"
    ),
            request_id = request_id
        )
    );
    assert!(!response.body.contains("PreconditionFailed"));
    assert!(!response.body.contains("wrong-etag"));
    assert!(!response.body.contains("<Condition>"));
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_get_conditional_wire_outcomes_retain_actual_evaluation() {
    const HOST_ID: &str = "contract-checked-conditions";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST_ID);
    create_test_bucket(&frontend, "contract-bucket");
    put_test_object(&frontend, "contract-bucket", "key", b"conditional payload");
    let (tx, rx) = std::sync::mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(HOST_ID, move |observation| {
        let _ = tx.send(observation);
    });
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let raw = send_raw_http_request(&addr, &contract_signed_get(&addr, &[]), b"");
    let baseline = ContractWireResponse::from_wire(&raw);
    assert_eq!(baseline.status, 200);
    assert_eq!(baseline.body, "conditional payload");
    // Entity validators are opaque outputs of the successful resource read,
    // reused as inputs; no CRC/UUID or timestamp reconstruction is performed.
    let etag = baseline.headers.get("etag").unwrap();
    let modified = baseline.headers.get("last-modified").unwrap();
    for (header, value, expected_status, identity, channel) in [
        (
            "if-match",
            "\"wrong-etag\"",
            412,
            "PreconditionFailed",
            "OrdinaryXml",
        ),
        (
            "if-none-match",
            etag.as_str(),
            304,
            "NotModified",
            "EmptyNotModified",
        ),
    ] {
        let raw =
            send_raw_http_request(&addr, &contract_signed_get(&addr, &[(header, value)]), b"");
        let response = ContractWireResponse::from_wire(&raw);
        assert_eq!(response.status, expected_status);
        if expected_status == 412 {
            let request_id = response.assert_xml_headers(HOST_ID, None);
            assert_eq!(response.body, format!(concat!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>PreconditionFailed</Code>",
                "<Message>At least one of the pre-conditions you specified did not hold</Message>",
                "<Condition>If-Match</Condition><RequestId>{request_id}</RequestId><HostId>contract-checked-conditions</HostId></Error>"
            ), request_id = request_id));
        } else {
            assert!(response.body.is_empty());
            assert_eq!(response.headers.get("etag"), Some(etag));
            assert_eq!(response.headers.get("last-modified"), Some(modified));
            assert_eq!(
                response.headers.get("x-amz-id-2").map(String::as_str),
                Some(HOST_ID)
            );
            assert!(!response.headers.get("x-amz-request-id").unwrap().is_empty());
            for name in [
                "content-type",
                "content-length",
                "transfer-encoding",
                "x-amz-version-id",
            ] {
                assert!(!response.headers.contains_key(name), "304 leaked {name}");
            }
        }
        let observation = rx.try_recv().expect("actual evaluated-condition mapping");
        assert_eq!(observation.profile, "Get { conditional: true }");
        assert_eq!(observation.stage, "Execution");
        assert_eq!(observation.identity, identity);
        assert_eq!(observation.channel, channel);
        assert_eq!(observation.wire_status, expected_status);
        assert_eq!(
            observation.source_code,
            if expected_status == 412 {
                "PreconditionFailed"
            } else {
                "NotModified"
            }
        );
        assert!(observation.evaluation_matches);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_raw_precondition_with_real_condition_headers_fails_closed_in_production_policy() {
    const HOST_ID: &str = "contract-unproven-condition";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST_ID);
    create_test_bucket(&frontend, "contract-bucket");
    put_test_object(&frontend, "contract-bucket", "key", b"conditional payload");
    let (tx, rx) = std::sync::mpsc::channel();
    let observer = crate::http::contracts::testing::observe_host(HOST_ID, move |observation| {
        let _ = tx.send(observation);
    });
    observer.use_production_policy();
    observer.replace_next_execution_source(Arc::new(ServerError::PreconditionFailed {
        condition: "If-Match",
    }));
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let raw = send_raw_http_request(
        &addr,
        &contract_signed_get(&addr, &[("if-match", "\"wrong-etag\"")]),
        b"",
    );
    assert_contract_opaque_invariant(&ContractWireResponse::from_wire(&raw), HOST_ID);
    let observation = rx.try_recv().expect("production invariant mapping");
    assert_eq!(observation.profile, "Get { conditional: true }");
    assert_eq!(observation.stage, "Execution");
    assert_eq!(observation.identity, "InvariantInternal");
    assert_eq!(observation.channel, "OrdinaryXml");
    assert_eq!(observation.wire_status, 500);
    assert_eq!(
        observation.source_code, "PreconditionFailed",
        "original source must not be replaced by its opaque projection"
    );
    assert!(!observation.evaluation_matches);
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_get_rejects_unrelated_operation_and_wrong_stage_sources() {
    const HOST_ID: &str = "contract-unrelated-source";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST_ID);
    create_test_bucket(&frontend, "contract-bucket");
    put_test_object(&frontend, "contract-bucket", "key", b"conditional payload");
    let (tx, rx) = std::sync::mpsc::channel();
    let observer = crate::http::contracts::testing::observe_host(HOST_ID, move |observation| {
        let _ = tx.send(observation);
    });
    observer.use_production_policy();
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    for error in [
        // Write metadata errors must never escape a GET contract.
        ServerError::InvalidRedirectLocation {
            reason: "private redirect".into(),
        },
        ServerError::InvalidTaggingHeader {
            value: "private tags".into(),
        },
        // Specialized write authorization is not generic GET access denial.
        ServerError::AccessControlListNotSupported,
        ServerError::SseCBlockedAccessDenied {
            requester_principal: "private principal".into(),
            action: "s3:PutObject".into(),
            resource: "private resource".into(),
        },
        // Object-lock protection belongs to retention updates/deletes, not GET
        // (or ordinary PUT, which creates a new version).
        ServerError::ObjectLockProtectedAccessDenied,
        // SSE-C parsing is valid for GET validation, but not execution.
        ServerError::MissingSseCustomerKey,
        ServerError::InvalidVersionId {
            argument_name: "versionId".into(),
            argument_value: "private version".into(),
        },
    ] {
        let source_code = error.s3_error_code();
        let source = Arc::new(error);
        observer.replace_next_execution_source(Arc::clone(&source));
        let raw = send_raw_http_request(
            &addr,
            &contract_signed_get(&addr, &[("if-match", "\"wrong-etag\"")]),
            b"",
        );
        assert_contract_opaque_invariant(&ContractWireResponse::from_wire(&raw), HOST_ID);
        let observation = rx.try_recv().expect("rejected execution source mapping");
        assert_eq!(observation.profile, "Get { conditional: true }");
        assert_eq!(observation.stage, "Execution");
        assert_eq!(observation.identity, "InvariantInternal");
        assert_eq!(observation.channel, "OrdinaryXml");
        assert_eq!(observation.wire_status, 500);
        assert_eq!(observation.source_code, source_code);
        assert!(std::sync::Weak::ptr_eq(
            &observation.source,
            &Arc::downgrade(&source)
        ));
        assert!(!observation.evaluation_matches);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_evaluation_from_another_request_cannot_borrow_current_dispatcher_context() {
    const HOST_ID: &str = "contract-replayed-condition";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST_ID);
    create_test_bucket(&frontend, "contract-bucket");
    put_test_object(&frontend, "contract-bucket", "key", b"conditional payload");
    let (tx, rx) = std::sync::mpsc::channel();
    let observer = crate::http::contracts::testing::observe_host(HOST_ID, move |observation| {
        let _ = tx.send(observation);
    });
    observer.use_production_policy();
    let first = contract_buffered_failed_get(&frontend, HOST_ID);
    assert_eq!(first.status_code, 412);
    let first_observation = rx.try_recv().unwrap();
    assert!(first_observation.evaluation_matches);
    let original_source = first_observation.source.upgrade().unwrap();
    assert!(matches!(
        original_source.as_ref(),
        ServerError::EvaluatedCondition(_)
    ));
    drop(first);
    observer.replace_next_execution_source(original_source);
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let raw = send_raw_http_request(
        &addr,
        &contract_signed_get(&addr, &[("if-match", "\"wrong-etag\"")]),
        b"",
    );
    assert_contract_opaque_invariant(&ContractWireResponse::from_wire(&raw), HOST_ID);
    let observation = rx
        .try_recv()
        .expect("replayed proof rejected at actual execution mapping");
    assert_eq!(observation.profile, "Get { conditional: true }");
    assert_eq!(observation.stage, "Execution");
    assert_eq!(observation.identity, "InvariantInternal");
    assert_eq!(observation.channel, "OrdinaryXml");
    assert_eq!(observation.wire_status, 500);
    assert_eq!(observation.source_code, "PreconditionFailed");
    assert!(!observation.evaluation_matches, "same subject, header and evaluated outcome are insufficient without the originating execution");
}

#[cfg(debug_assertions)]
#[test]
fn scoped_unproven_condition_is_a_diagnostic_programming_failure_in_debug() {
    const HOST_ID: &str = "contract-debug-condition";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST_ID);
    create_test_bucket(&frontend, "contract-bucket");
    put_test_object(&frontend, "contract-bucket", "key", b"conditional payload");
    let observer = crate::http::contracts::testing::observe_host(HOST_ID, |_| {});
    observer.replace_next_execution_source(Arc::new(ServerError::PreconditionFailed {
        condition: "If-Match",
    }));
    let failure = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        contract_buffered_failed_get(&frontend, HOST_ID)
    })) {
        Err(failure) => failure,
        Ok(_) => panic!("unproven conditional source must not render a 412"),
    };
    let message = failure
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| failure.downcast_ref::<&str>().copied())
        .unwrap();
    assert!(message.contains("error contract rejected Get"), "{message}");
    assert!(
        message.contains("Execution: PreconditionFailed"),
        "{message}"
    );
}
