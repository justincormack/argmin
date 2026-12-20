// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_object_lock_rejections_precede_body_and_preserve_the_original_object() {
    const HOST: &str = "contract-put-object-lock";
    const PATH: &str = "/contract-bucket/key";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_bucket_with_lock_setting(&frontend, "contract-bucket", true);
    put_test_object(&frontend, "contract-bucket", "key", b"original");
    let (tx, rx) = std::sync::mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(HOST, move |obs| {
        tx.send(obs).unwrap();
    });
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let mode = ("x-amz-object-lock-mode", "GOVERNANCE");
    let date = (
        "x-amz-object-lock-retain-until-date",
        "2099-01-01T00:00:00Z",
    );
    let hold = ("x-amz-object-lock-legal-hold", "OFF");
    let past = (date.0, "2001-01-01T00:00:00.123+01:00");
    let invalid = (date.0, "bad");
    let bad_mode = (mode.0, "bad\"&<>");
    let bad_hold = (hold.0, "off");
    let paired =
        "x-amz-object-lock-retain-until-date and x-amz-object-lock-mode must both be supplied";
    let arguments = [
        (
            vec![bad_mode, bad_hold],
            "MissingDate",
            paired,
            date.0,
            None,
        ),
        (vec![invalid, bad_hold], "MissingMode", paired, mode.0, None),
        (
            vec![mode, mode, date, invalid],
            "DuplicateDate",
            "Multiple WORM retention dates are not allowed",
            date.0,
            Some("bad"),
        ),
        (
            vec![mode, bad_mode, hold, hold],
            "DuplicateMode",
            "Multiple WORM retention modes are not allowed",
            mode.0,
            Some("bad\"&amp;&lt;&gt;"),
        ),
        (
            vec![hold, bad_hold, mode],
            "DuplicateLegalHold",
            "Multiple WORM legal hold values are not allowed",
            hold.0,
            Some("off"),
        ),
        (
            vec![bad_mode, invalid, bad_hold],
            "InvalidLegalHold",
            "Legal Hold must be either of 'ON' or 'OFF'",
            hold.0,
            Some("off"),
        ),
        (
            vec![bad_mode, invalid],
            "InvalidDate",
            "The retain until date must be provided in ISO 8601 format",
            date.0,
            Some("bad"),
        ),
        (
            vec![bad_mode, past],
            "PastDate",
            "The retain until date must be in the future!",
            date.0,
            Some(past.1),
        ),
        (
            vec![bad_mode, date],
            "InvalidMode",
            "Unknown wormMode directive.",
            mode.0,
            Some("bad\"&amp;&lt;&gt;"),
        ),
    ];
    for streaming in [false, true] {
        for (headers, kind, message, name, value) in &arguments {
            let response =
                contract_validation_put(&frontend, &addr, streaming, PATH, headers).await;
            assert_eq!(response.status, 400, "{kind}: {}", response.body);
            let id = response.assert_xml_headers(HOST, None);
            let value = value
                .map(|v| format!("<ArgumentValue>{v}</ArgumentValue>"))
                .unwrap_or_default();
            assert_eq!(response.body,format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InvalidArgument</Code><Message>{message}</Message>\
                 <ArgumentName>{name}</ArgumentName>{value}<RequestId>{id}</RequestId><HostId>{HOST}</HostId></Error>"
            ));
            let obs = rx.try_recv().unwrap();
            assert_eq!(obs.identity, format!("PutValidation(ObjectLock({kind}))"));
            assert_eq!(obs.stage, "Validation");
            assert_eq!(obs.source_code, "InvalidArgument");
            assert!(obs
                .profile
                .contains(if streaming { "Streaming" } else { "Buffered" }));
        }
        for (competing, status, code) in [
            (("content-md5", "bad"), 400, "InvalidDigest"),
            (
                ("x-amz-server-side-encryption", "bad"),
                400,
                "InvalidArgument",
            ),
            (("x-amz-acl", "bad"), 400, "InvalidArgument"),
            (("x-amz-tagging", "=bad"), 400, "InvalidArgument"),
            (
                ("x-amz-expected-bucket-owner", "999999999999"),
                403,
                "AccessDenied",
            ),
        ] {
            let response = contract_validation_put(
                &frontend,
                &addr,
                streaming,
                PATH,
                &[mode, mode, competing],
            )
            .await;
            assert_eq!(response.status, status, "{}", response.body);
            assert!(
                response.body.contains(&format!("<Code>{code}</Code>")),
                "{}",
                response.body
            );
            if code == "InvalidArgument" {
                assert!(
                    response
                        .body
                        .contains(&format!("<ArgumentName>{}</ArgumentName>", competing.0)),
                    "{}",
                    response.body
                );
            }
            assert_eq!(rx.try_recv().unwrap().source_code, code);
        }
        for headers in [vec![mode, date], vec![hold], vec![(hold.0, "ON")]] {
            let response =
                contract_validation_put(&frontend, &addr, streaming, PATH, &headers).await;
            assert_eq!(response.status, 400);
            let id = response.assert_xml_headers(HOST, None);
            assert_eq!(response.body,format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InvalidRequest</Code>\
                 <Message>Content-MD5 OR x-amz-checksum- HTTP header is required for Put Object requests with Object Lock parameters</Message>\
                 <RequestId>{id}</RequestId><HostId>{HOST}</HostId></Error>"
            ));
            assert_eq!(
                rx.try_recv().unwrap().identity,
                "PutChecksum(ObjectLockRequiresChecksum)"
            );
        }
        // The shared s3-tests harness aborts on any HTTP 500. Exercise
        // the observed AWS duration overflow through the HTTP server here.
        let response = contract_validation_put(
            &frontend,
            &addr,
            streaming,
            PATH,
            &[mode, (date.0, "9999-01-01T00:00:00Z")],
        )
        .await;
        assert_eq!(response.status, 500);
        let id = response.assert_xml_headers(HOST, None);
        assert_eq!(
            response.body,
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InternalError</Code>\
             <Message>We encountered an internal error. Please try again.</Message>\
             <RequestId>{id}</RequestId><HostId>{HOST}</HostId></Error>"
            )
        );
        assert_eq!(
            rx.try_recv().unwrap().identity,
            "PutValidation(ObjectLock(DurationOverflow))"
        );
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                .unwrap(),
            0
        );
        let read = send_raw_http_request(&addr, &contract_signed_get(&addr, &[]), b"");
        assert_eq!(ContractWireResponse::from_wire(&read).body, "original");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_object_lock_expiring_during_body_keeps_original_argument_at_commit() {
    const HOST: &str = "contract-put-retention-expiry";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_bucket_with_lock_setting(&frontend, "contract-bucket", true);
    let (tx, rx) = std::sync::mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(HOST, move |obs| {
        tx.send(obs).unwrap();
    });
    let until = storage::clock::current_time_millis() / 1000 + 60;
    let date = crate::http::xml::format_timestamp_secs(until).replace('Z', ".000Z");
    let req = contract_buffered_put_headers(
        "/contract-bucket/key",
        b"hello",
        &[
            ("x-amz-object-lock-mode", "GOVERNANCE"),
            ("x-amz-object-lock-retain-until-date", &date),
            ("content-length", "5"),
            ("content-md5", "XUFAKrxLKna5cZ2REBfFkg=="),
        ],
    );
    let crate::http::router::StreamingRoute::PutObject(selected) =
        frontend.streaming_route_for_test(req).unwrap()
    else {
        panic!("expected ordinary PUT");
    };
    let prepared = crate::http::StreamingPutRequest::new(selected)
        .prepare(&frontend, false)
        .into_result()
        .unwrap_or_else(|failure| panic!("prepare: {:?}", failure.error()));
    let ready = super::put_body::single_for_test(prepared, b"hello").unwrap();
    let result = storage::clock::with_time_override(until * 1000, || {
        crate::http::contracts::execute_put(
            &frontend,
            ready,
            HttpFrontend::put_single_segment_object,
        )
    });
    let Err(failure) = result else {
        panic!("expired retention allowed commit");
    };
    let response = contract_collect_buffered_put(failure.render()).await;
    assert_eq!(response.status, 400, "{}", response.body);
    let id = response.assert_xml_headers(HOST, None);
    assert_eq!(response.body, format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InvalidArgument</Code>\
         <Message>The retain until date must be in the future!</Message>\
         <ArgumentName>x-amz-object-lock-retain-until-date</ArgumentName><ArgumentValue>{date}</ArgumentValue>\
         <RequestId>{id}</RequestId><HostId>{HOST}</HostId></Error>"
    ));
    let observation = rx.try_recv().unwrap();
    assert_eq!(observation.stage, "Execution");
    assert_eq!(observation.identity, "PutValidation(ObjectLock(PastDate))");
}

fn set_contract_default_retention(frontend: &HttpFrontend, enabled: bool) {
    frontend
        .coordinator
        .put_bucket_object_lock_configuration(
            &crate::coordinator::PutBucketObjectLockConfigurationRequest {
                bucket: bucket_request("contract-bucket"),
                config: crate::coordinator::BucketObjectLockConfigurationUpdate {
                    object_lock_enabled: Some(true),
                    default_retention: enabled.then(|| s3_types::ObjectLockDefaultRetention {
                        mode: s3_types::ObjectLockMode::Governance,
                        period: s3_types::RetentionPeriod::days(1).unwrap(),
                    }),
                },
            },
        )
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_object_lock_default_retention_checks_the_publication_snapshot() {
    const HOST: &str = "contract-put-default-retention";
    const PATH: &str = "/contract-bucket/key";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_bucket_with_lock_setting(&frontend, "contract-bucket", true);
    let (tx, rx) = std::sync::mpsc::channel();
    let observer = crate::http::contracts::testing::observe_host(HOST, move |obs| {
        tx.send(obs).unwrap();
    });
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let large = vec![0x42; storage::INTERNAL_SEGMENT_SIZE + 1];
    for streaming in [false, true] {
        set_contract_default_retention(&frontend, true);
        for body in [b"".as_slice(), b"hello"] {
            let response =
                contract_put_with_body(&frontend, &addr, streaming, PATH, &[], body).await;
            assert_eq!(response.status, 400, "{}", response.body);
            let obs = rx.try_recv().unwrap();
            assert_eq!(obs.identity, "PutChecksum(ObjectLockRequiresChecksum)");
            assert_eq!(obs.stage, "Validation");
        }
        for body in [b"hello".as_slice(), &large] {
            set_contract_default_retention(&frontend, false);
            let promoted = streaming && body.len() > storage::INTERNAL_SEGMENT_SIZE;
            observer.on_next_put_commit(move |frontend| {
                if promoted {
                    assert_eq!(
                        storage::test_support::stream_upload_session_count(
                            &frontend.test_storage_cluster
                        )
                        .unwrap(),
                        1
                    );
                }
                set_contract_default_retention(frontend, true);
            });
            let response =
                contract_put_with_body(&frontend, &addr, streaming, PATH, &[], body).await;
            assert_eq!(response.status, 400, "{}", response.body);
            let id = response.assert_xml_headers(HOST, None);
            assert_eq!(response.body, format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InvalidRequest</Code>\
                 <Message>Content-MD5 OR x-amz-checksum- HTTP header is required for Put Object requests with Object Lock parameters</Message>\
                 <RequestId>{id}</RequestId><HostId>{HOST}</HostId></Error>"
            ));
            let obs = rx.try_recv().unwrap();
            assert_eq!(obs.identity, "PutChecksum(ObjectLockRequiresChecksum)");
            assert_eq!(obs.stage, "Execution");
            assert_eq!(
                storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                    .unwrap(),
                0
            );
            assert_signed_head_not_found(&addr, "contract-bucket", "key");
        }
    }
    for streaming in [false, true] {
        set_contract_default_retention(&frontend, false);
        observer.on_next_put_commit(|frontend| set_contract_default_retention(frontend, true));
        let response = contract_put_with_body(
            &frontend,
            &addr,
            streaming,
            PATH,
            &[("content-md5", "XUFAKrxLKna5cZ2REBfFkg==")],
            b"hello",
        )
        .await;
        assert_eq!(response.status, 200, "{}", response.body);
        let read = send_raw_http_request(&addr, &contract_signed_get(&addr, &[]), b"");
        let read = ContractWireResponse::from_wire(&read);
        assert_eq!(read.body, "hello");
        assert!(read
            .headers
            .iter()
            .any(|(n, v)| n.eq_ignore_ascii_case("x-amz-object-lock-mode") && v == "GOVERNANCE"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn put_object_retention_out_of_range_preserves_previous_deadline() {
    use base64::Engine as _;

    const HOST: &str = "contract-retention-update";
    const PATH: &str = "/contract-bucket/key?retention=";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_bucket_with_lock_setting(&frontend, "contract-bucket", true);
    put_test_object(&frontend, "contract-bucket", "key", b"original");
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    for (date, expected) in [
        ("2099-01-01T00:00:00.999Z", 200),
        ("9999-01-01T00:00:00Z", 500),
        ("292278994-08-17T07:12:55.808Z", 500),
        ("300000000-01-01T00:00:00Z", 500),
    ] {
        let xml = format!(
            "<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>{date}</RetainUntilDate></Retention>"
        );
        let md5 = base64::engine::general_purpose::STANDARD
            .encode(argmin_crypto::digest::md5(xml.as_bytes()));
        let response = contract_put_with_body(
            &frontend,
            &addr,
            true,
            PATH,
            &[("content-md5", &md5)],
            xml.as_bytes(),
        )
        .await;
        assert_eq!(response.status, expected, "{date}: {}", response.body);
        if expected == 200 {
            continue;
        }
        let id = response.assert_xml_headers(HOST, None);
        assert_eq!(
            response.body,
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InternalError</Code>\
             <Message>We encountered an internal error. Please try again.</Message>\
             <RequestId>{id}</RequestId><HostId>{HOST}</HostId></Error>"
            )
        );
    }
    let read = send_raw_http_request(&addr, &contract_signed_get_at(&addr, PATH, &[]), b"");
    let response = ContractWireResponse::from_wire(&read);
    assert_eq!(response.status, 200);
    assert!(response
        .body
        .contains("<RetainUntilDate>2099-01-01T00:00:00.999Z</RetainUntilDate>"));
}
