// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

fn contract_signed_get(addr: &str, extra: &[(&str, &str)]) -> String {
    contract_signed_get_at(addr, "/contract-bucket/key", extra)
}

fn contract_signed_get_at(addr: &str, target: &str, extra: &[(&str, &str)]) -> String {
    let signed = sign_headers("GET", target, addr, b"", extra);
    let extra: String = extra
        .iter()
        .map(|(name, value)| format!("{name}: {value}\r\n"))
        .collect();
    format!("GET {target} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\n{extra}Connection: close\r\n\r\n", signed.authorization, signed.amz_date, signed.amz_content_sha256)
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_get_disclosure_precedes_conditional_evaluation_on_object_writer_buckets() {
    const HOST: &str = "contract-get-disclosure";
    const BUCKET: &str = "contract-bucket";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_bucket_with_lock_setting(&frontend, BUCKET, true);
    let marker = frontend
        .coordinator
        .delete_object(&crate::coordinator::DeleteObjectRequest {
            object: crate::coordinator::ObjectVersionRequest::from_object(object_request(BUCKET, "dead"), None),
            bypass_governance: false,
            cond: &server_core::conditional::DeleteCondition::None,
        })
        .unwrap()
        .version_id
        .unwrap()
        .to_string();
    let (tx, rx) = std::sync::mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(HOST, move |event| {
        tx.send(event).unwrap();
    });
    let (addr, _server) = start_test_server(frontend).await;
    let explicit = format!("dead?versionId={marker}");
    for (path, status, identity, code) in [
        ("absent", 404, "GetMissingKey", "NoSuchKey"),
        ("absent?versionId=null", 404, "GetMissingVersion", "NoSuchVersion"),
        ("dead", 404, "GetCurrentMarker", "NoSuchKey"),
        (&explicit, 405, "GetMarkerVersion", "MethodNotAllowed"),
    ] {
        let target = format!("/{BUCKET}/{path}");
        for anonymous in [false, true] {
            let request = if anonymous {
                format!("GET {target} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n")
            } else {
                contract_signed_get_at(&addr, &target, &[("if-match", "*"), ("range", "bytes=99-")])
            };
            let mut response = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, b""));
            assert_eq!(response.status, if anonymous { 403 } else { status }, "{}", response.body);
            if !anonymous && path.starts_with("dead") {
                assert_eq!(response.headers.remove("x-amz-version-id").as_ref(), Some(&marker));
                assert_eq!(response.headers.remove("x-amz-delete-marker").as_deref(), Some("true"));
                if status == 405 {
                    assert_eq!(response.headers.remove("allow").as_deref(), Some("DELETE"));
                    assert!(response.headers.remove("last-modified").is_some());
                }
            }
            response.assert_xml_headers(HOST, None);
            let observed = rx.try_recv().unwrap();
            assert_eq!(observed.identity, if anonymous { "GetHidden" } else { identity });
            assert_eq!(observed.source_code, if anonymous { "AccessDenied" } else { code });
            assert_eq!(observed.stage, "Execution");
            assert!(!observed.evaluation_matches);
        }
    }
    // Even a conditional malformed version must be hidden before execution.
    for condition in ["", "If-Match: *\r\n", "If-Modified-Since: junk\r\n"] {
        let request = format!(
            "GET /{BUCKET}/dead?versionId=bad HTTP/1.1\r\nHost: {addr}\r\n{condition}Connection: close\r\n\r\n"
        );
        let response = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, b""));
        assert_eq!(response.status, 403, "{}", response.body);
        response.assert_xml_headers(HOST, None);
        let observed = rx.try_recv().unwrap();
        assert_eq!(observed.identity, "GetHidden");
        assert_eq!(observed.source_code, "AccessDenied");
        assert_eq!(observed.stage, "Admission");
        assert!(!observed.evaluation_matches);
    }

}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_get_bucket_and_live_denials_precede_conditional_execution() {
    const HOST: &str = "contract-get-authorization";
    const BUCKET: &str = "contract-bucket";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_test_bucket(&frontend, BUCKET);
    put_test_object(&frontend, BUCKET, "key", b"live");
    frontend.coordinator.put_bucket_policy(&crate::coordinator::PutBucketPolicyRequest {
        bucket: bucket_request(BUCKET),
        config: r#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::contract-bucket/*"}]}"#,
        confirm_remove_self_bucket_access: false,
    }).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(HOST, move |event| {
        tx.send(event).unwrap();
    });
    let (addr, _server) = start_test_server(frontend).await;
    let mismatch = ("x-amz-expected-bucket-owner", "000000000000");
    let condition = ("if-match", "\"wrong\"");
    for (path, headers, identity, stage) in [
        ("/missing-bucket/key", &[condition][..], "GetMissingBucket", "Admission"),
        ("/missing-bucket/key?partNumber=bad", &[mismatch], "GetMissingBucket", "Admission"),
        ("/contract-bucket/key", &[condition, mismatch], "GetOwnerMismatch", "Admission"),
        ("/contract-bucket/key?versionId=bad", &[condition, mismatch], "GetOwnerMismatch", "Admission"),
        ("/contract-bucket/key?partNumber=bad", &[mismatch], "GetOwnerMismatch", "Admission"),
        // The fixture's AKID principal has no verified AWS account.
        ("/contract-bucket/key", &[condition, ("range", "bytes=99-")], "GetLiveDenied", "Execution"),
    ] {
        let request = contract_signed_get_at(&addr, path, headers);
        let response = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, b""));
        let missing = identity == "GetMissingBucket";
        assert_eq!(response.status, if missing { 404 } else { 403 }, "{}", response.body);
        response.assert_xml_headers(HOST, None);
        let observed = rx.try_recv().unwrap();
        assert_eq!(observed.identity, identity, "{path}");
        assert_eq!(observed.stage, stage);
        assert_eq!(observed.source_code, if missing { "NoSuchBucket" } else { "AccessDenied" });
        assert!(!observed.evaluation_matches);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_get_selection_distinguishes_validation_from_snapshot_failures() {
    const HOST: &str = "contract-get-selection";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_test_bucket(&frontend, "contract-bucket");
    put_test_object(&frontend, "contract-bucket", "key", b"payload");
    let (tx, rx) = std::sync::mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(HOST, move |event| {
        tx.send(event).unwrap();
    });
    let (addr, _server) = start_test_server(frontend).await;
    const MODE: &str = "x-amz-checksum-mode";
    let mismatch = ("if-match", "\"different\"");
    for (query, headers, status, identity, code) in [
        ("partNumber=10001", &[][..], 400, "GetSelection(PartNumber)", "InvalidArgument"),
        ("partNumber=bad", &[("range", "invalid")], 400, "GetSelection(RangeWithPart)", "InvalidRequest"),
        ("response-content-type=%E2%82%AC", &[], 400, "GetSelection(OverrideEncoding)", "InvalidArgument"),
        ("", &[mismatch, (MODE, "DISABLED")], 400, "GetSelection(InvalidChecksumMode)", "InvalidRequest"),
        ("", &[mismatch, (MODE, "ENABLED"), (MODE, "second")], 400, "GetSelection(DuplicateChecksumMode)", "InvalidArgument"),
        ("partNumber=10000", &[], 416, "GetInvalidPartNumber", "InvalidPartNumber"),
        ("", &[("range", "bytes=-0")], 416, "GetInvalidRange", "InvalidRange"),
    ] {
        let path = format!("/contract-bucket/key?{query}&response-content-type=text/plain");
        let request = contract_signed_get_at(&addr, &path, headers);
        let response = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, b""));
        assert_eq!(response.status, status, "{}", response.body);
        response.assert_xml_headers(HOST, None);
        assert_eq!(response.headers["transfer-encoding"], "chunked");
        assert!(!response.headers.contains_key("content-length"));
        assert!(response.body.contains(&format!("<Code>{code}</Code>")));
        let observed = rx.try_recv().unwrap();
        assert_eq!(observed.identity, identity);
        assert_eq!(observed.stage, if status == 400 { "Validation" } else { "Execution" });
        assert_eq!(observed.source_code, code);
        assert_eq!(observed.channel, "OrdinaryXml");
        assert!(!observed.evaluation_matches);
    }
    // Read the octets directly. A UTF-8 response reader would hide the
    // distinction between the Latin-1 header and an invalid UTF-8 sequence.
    for (query, headers) in [("", &[][..]), ("partNumber=1&", &[]), ("", &[("range", "bytes=1-2")])] {
        let path = format!("/contract-bucket/key?{query}response-content-type=a%C3%A9%0D%0Ab");
        let request = contract_signed_get_at(&addr, &path, headers);
        let wire = send_raw_http_request_until_transport_end(&addr, &request, b"");
        let expected = b"\r\ncontent-type: a\xe9  b\r\n";
        assert!(wire.windows(expected.len()).any(|window| window.eq_ignore_ascii_case(expected)), "{wire:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_get_version_validation_precedes_execution_and_preserves_explicit_null() {
    const HOST: &str = "contract-get-version";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_test_bucket(&frontend, "contract-bucket");
    put_test_object(&frontend, "contract-bucket", "key", b"payload");
    let (tx, rx) = std::sync::mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(HOST, move |observation| {
        tx.send(observation).unwrap();
    });
    let (addr, _server) = start_test_server(frontend).await;
    let get = |target, headers: &[(&str, &str)]| {
        let request = contract_signed_get_at(&addr, target, headers);
        ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, b""))
    };
    let mismatch = [("if-match", "\"different\"")];
    for (target, argument) in [
        ("/contract-bucket/key?versionId=0", "0"),
        ("/contract-bucket/key?versionId=%2B1", "+1"),
        ("/contract-bucket/key?versionId=%2B01", "+01"),
        ("/contract-bucket/key?versionId=bad%26%3C", "bad&amp;&lt;"),
        ("/contract-bucket/key?versionId=bad%00key", "bad&#0;key"),
        ("/contract-bucket/key?versionId=bad%01key", "bad&#1;key"),
        ("/contract-bucket/key?versionId=01&partNumber=0", "01"),
    ] {
        let response = get(target, &mismatch);
        assert_eq!(response.status, 400, "{}", response.body);
        assert_eq!(response.headers["transfer-encoding"], "chunked");
        assert!(!response.headers.contains_key("content-length"));
        let id = response.assert_xml_headers(HOST, None);
        assert_eq!(
            response.body,
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InvalidArgument</Code>\
                 <Message>Invalid version id specified</Message><ArgumentName>versionId</ArgumentName>\
                 <ArgumentValue>{argument}</ArgumentValue><RequestId>{id}</RequestId><HostId>{HOST}</HostId></Error>"
            )
        );
        let observed = rx.try_recv().unwrap();
        assert_eq!(observed.stage, "Validation");
        assert_eq!(observed.identity, "GetVersionId");
        assert_eq!(observed.source_code, "InvalidArgument");
        assert!(!observed.evaluation_matches);
    }

    let invalid = "/contract-bucket/key?versionId=0";
    let encryption = get(invalid, &[("x-amz-server-side-encryption", "AES256")]);
    assert_eq!(encryption.status, 400);
    assert!(encryption
        .body
        .contains("<ArgumentName>x-amz-server-side-encryption</ArgumentName>"));
    assert_eq!(rx.try_recv().unwrap().identity, "GetEncryptionHeader");

    let customer = get(
        invalid,
        &[("x-amz-server-side-encryption-customer-algorithm", "AES256")],
    );
    assert_eq!(customer.status, 400);
    assert!(customer
        .body
        .contains("must provide an appropriate secret key."));
    assert_eq!(rx.try_recv().unwrap().stage, "Validation");

    let anonymous = format!(
        "GET {invalid}&response-content-type=text/plain HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
    );
    let overrides = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &anonymous, b""));
    assert_eq!(overrides.status, 400);
    assert!(overrides
        .body
        .contains("cannot be used for anonymous GET requests."));
    assert_eq!(rx.try_recv().unwrap().stage, "Validation");

    for target in [
        "/contract-bucket/key",
        "/contract-bucket/key?versionId=null",
    ] {
        let response = get(target, &mismatch);
        assert_eq!(response.status, 412, "{}", response.body);
        let observed = rx.try_recv().unwrap();
        assert_eq!(observed.stage, "Execution");
        assert!(observed.evaluation_matches);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn copy_source_version_validation_uses_the_selected_copy_operation() {
    const HOST: &str = "contract-copy-version";
    const REJECTED: &str = "private-copy-version-canary";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    let upload = create_test_bucket_and_upload(&frontend, "contract-bucket", "destination");
    let (addr, _server) = start_test_server(frontend).await;
    let path = "/contract-bucket/destination";
    let part = format!("{path}?partNumber=1&uploadId={upload}");
    for (path, version, code, fields) in [
        (path, REJECTED, "InvalidRequest", "<Message>Invalid Request</Message>"),
        (
            part.as_str(),
            "0",
            "InvalidArgument",
            "<Message>Invalid version id specified</Message>\
             <ArgumentName>x-amz-copy-source</ArgumentName><ArgumentValue>0</ArgumentValue>",
        ),
    ] {
        let source = format!("/contract-bucket/source?versionId={version}");
        let signed = sign_headers("PUT", path, &addr, b"", &[("x-amz-copy-source", &source)]);
        let request = format!(
            "PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\n\
             x-amz-content-sha256: {}\r\nx-amz-copy-source: {source}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            signed.authorization, signed.amz_date, signed.amz_content_sha256
        );
        let wire = send_raw_http_request(&addr, &request, b"");
        assert!(!wire.contains(REJECTED));
        let response = ContractWireResponse::from_wire(&wire);
        assert_eq!(response.status, 400, "{}", response.body);
        let id = response.assert_xml_headers(HOST, None);
        assert_eq!(
            response.body,
            format!(
                "<Error><Code>{code}</Code>{fields}<RequestId>{id}</RequestId><HostId>{HOST}</HostId></Error>"
            )
        );

        let records = observability::flight_recorder_snapshot();
        let error = records
            .iter()
            .find(|event| event.request_id == id && event.event == "request_error")
            .expect("copy request error diagnostic");
        let diagnostic = format!("error_code={code} cause_label=invalid_version_id");
        assert!(error.detail.contains(&diagnostic), "{}", error.detail);
        assert!(records
            .iter()
            .filter(|event| event.trace_id == error.trace_id)
            .all(|event| !event.detail.contains(REJECTED)));
    }
}

fn contract_buffered_failed_get(frontend: &HttpFrontend) -> DispatchedResponse {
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
    frontend.handle_s3_request(request)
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
        // Untyped sources cannot substitute for a selected GET rejection or
        // for evidence from the authorized part/range snapshot.
        ServerError::InvalidPartNumber { part_number: 2, parts_count: 1 },
        ServerError::InvalidRange { range_requested: "bytes=99-".into(), total_size: 5 },
        ServerError::GetSelection(server_core::error::GetSelectionError::PartNumber),
        // The snapshot is the sole authority for disclosing absence or marker metadata.
        ServerError::ObjectNotFound { bucket: "private".into(), key: "private".into() },
        ServerError::VersionNotFound { bucket: "private".into(), key: "private".into(), version_id: "42".into() },
        ServerError::DeleteMarkerHit { bucket: "private".into(), key: "private".into() },
        ServerError::GetDeleteMarkerMethodNotAllowed,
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
    let first = contract_buffered_failed_get(&frontend);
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
        contract_buffered_failed_get(&frontend)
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
