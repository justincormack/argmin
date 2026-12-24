// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

fn configure_contract_cors(frontend: &HttpFrontend) {
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: bucket_request("contract-bucket"),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod><ExposeHeader>ETag</ExposeHeader></CORSRule></CORSConfiguration>",
    }).unwrap();
}

fn assert_active_contract_cors(response: &ContractWireResponse) {
    for (name, expected) in [
        ("access-control-allow-origin", "https://example.com"),
        ("access-control-allow-methods", "GET"),
        ("access-control-allow-credentials", "true"),
        ("access-control-expose-headers", "ETag"),
        (
            "vary",
            "Origin, Access-Control-Request-Headers, Access-Control-Request-Method",
        ),
    ] {
        assert_eq!(
            response.headers.get(name).map(String::as_str),
            Some(expected),
            "{name}"
        );
    }
    for name in [
        "etag",
        "x-amz-version-id",
        "x-amz-delete-marker",
        "content-range",
        "x-amz-server-side-encryption",
    ] {
        assert!(
            !response.headers.contains_key(name),
            "error leaked successful object header {name}"
        );
    }
}

fn contract_expected_octets(text: &str) -> String {
    text.as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<Vec<_>>()
        .join(" ")
}

fn cors_bucket_request(bucket: &str, principal: &str) -> crate::coordinator::BucketRequest<'static> {
    crate::coordinator::BucketRequest::new(
        storage::BucketName::try_from(bucket.to_owned()).unwrap(),
        server_core::coordinator::test_helpers::requester(principal),
        None,
    )
}

fn recreate_contract_bucket(frontend: &HttpFrontend, bucket: &str, principal: &str, cors_config: &str) {
    frontend
        .coordinator
        .delete_bucket(&cors_bucket_request(bucket, principal))
        .unwrap();
    // Local bucket deletion converges asynchronously.
    let mut recreated = false;
    for _ in 0..100 {
        let result = frontend
            .coordinator
            .create_bucket(&crate::coordinator::CreateBucketRequest {
                name: storage::BucketName::try_from(bucket.to_owned()).unwrap(),
                requester: server_core::coordinator::test_helpers::requester(principal),
                namespace: s3_types::BucketNamespace::Global,
                acl: crate::coordinator::CreateBucketAcl::DefaultPrivate,
                ownership: crate::coordinator::BucketObjectOwnership::ObjectWriter,
                object_lock_enabled: false,
            });
        if result.is_ok() {
            recreated = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(recreated, "replacement bucket could not be created");
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: cors_bucket_request(bucket, principal),
        config: cors_config,
    }).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn bucket_tagging_cors_uses_authorization_snapshot_after_bucket_recreation() {
    const BUCKET: &str = "contract-bucket";
    const ORIGINAL: &str = "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod><AllowedMethod>PUT</AllowedMethod><AllowedMethod>DELETE</AllowedMethod></CORSRule></CORSConfiguration>";
    const REPLACEMENT: &str = "<CORSConfiguration><CORSRule><AllowedOrigin>https://other.example</AllowedOrigin><AllowedMethod>GET</AllowedMethod><AllowedMethod>PUT</AllowedMethod><AllowedMethod>DELETE</AllowedMethod></CORSRule></CORSConfiguration>";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from("bucket-tagging-cors-snapshot");
    create_test_bucket(&frontend, BUCKET);
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let observer = crate::http::contracts::testing::observe_host(
        frontend.host_id.as_ref(),
        |_| {},
    );
    for (method, body, owner_mismatch, status) in [
        ("GET", b"".as_slice(), false, 404),
        ("PUT", b"<Tagging><TagSet><Tag><Key>a</Key><Value>b</Value></Tag></TagSet></Tagging>".as_slice(), false, 204),
        ("DELETE", b"".as_slice(), false, 204),
        ("GET", b"".as_slice(), true, 403),
    ] {
        frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
            bucket: bucket_request(BUCKET),
            config: ORIGINAL,
        }).unwrap();
        let path = format!("/{BUCKET}?tagging");
        // Content-MD5 for the fixed PUT tagging XML fixture above.
        let md5 = "jqzPL3CP1xqTN8blcrX3gg==";
        let mut extra = vec![("origin", "https://example.com")];
        if method == "PUT" {
            extra.push(("content-md5", md5));
        }
        if owner_mismatch {
            extra.push(("x-amz-expected-bucket-owner", "999999999999"));
        }
        let signed = sign_headers(method, &path, &addr, body, &extra);
        let owner_header = if owner_mismatch {
            "x-amz-expected-bucket-owner: 999999999999\r\n"
        } else {
            ""
        };
        let md5_header = if method == "PUT" {
            format!("Content-MD5: {md5}\r\n")
        } else {
            String::new()
        };
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nOrigin: https://example.com\r\n{owner_header}{md5_header}Content-Length: {}\r\nConnection: close\r\n\r\n",
            signed.authorization, signed.amz_date, signed.amz_content_sha256, body.len()
        );
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        observer.pause_next_legacy_cors_enrichment(entered_tx, release_rx);
        let wire = tokio::task::spawn_blocking({
            let addr = addr.clone();
            let body = body.to_vec();
            move || send_raw_http_request(&addr, &request, &body)
        });
        entered_rx.await.expect("tagging response reached CORS enrichment");
        recreate_contract_bucket(&frontend, BUCKET, TEST_ACCESS_KEY, REPLACEMENT);
        release_tx.send(()).unwrap();
        let response = ContractWireResponse::from_wire(&wire.await.unwrap());
        assert_eq!(response.status, status, "{method} owner_mismatch={owner_mismatch}: {}", response.body);
        assert_eq!(response.headers.get("access-control-allow-origin").map(String::as_str), Some("https://example.com"), "{method} owner_mismatch={owner_mismatch}: {}", response.body);
        assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn object_tagging_cors_uses_authorization_snapshot_after_bucket_recreation() {
    const BUCKET: &str = "contract-bucket";
    const ORIGINAL: &str = "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod><AllowedMethod>PUT</AllowedMethod><AllowedMethod>DELETE</AllowedMethod></CORSRule></CORSConfiguration>";
    const REPLACEMENT: &str = "<CORSConfiguration><CORSRule><AllowedOrigin>https://other.example</AllowedOrigin><AllowedMethod>GET</AllowedMethod><AllowedMethod>PUT</AllowedMethod><AllowedMethod>DELETE</AllowedMethod></CORSRule></CORSConfiguration>";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from("object-tagging-cors-snapshot");
    create_test_bucket(&frontend, BUCKET);
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let observer = crate::http::contracts::testing::observe_host(frontend.host_id.as_ref(), |_| {});
    for (method, body, owner_mismatch, key, status) in [
        ("GET", b"".as_slice(), false, "tagged", 200),
        ("PUT", b"<Tagging><TagSet><Tag><Key>a</Key><Value>b</Value></Tag></TagSet></Tagging>".as_slice(), false, "tagged", 200),
        ("DELETE", b"".as_slice(), false, "tagged", 204),
        ("GET", b"".as_slice(), true, "tagged", 403),
        ("GET", b"".as_slice(), false, "absent", 404),
    ] {
        if key == "tagged" {
            put_test_object(&frontend, BUCKET, key, b"payload");
        }
        frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
            bucket: bucket_request(BUCKET),
            config: ORIGINAL,
        }).unwrap();
        let path = format!("/{BUCKET}/{key}?tagging");
        let mut extra = vec![("origin", "https://example.com")];
        if owner_mismatch {
            extra.push(("x-amz-expected-bucket-owner", "999999999999"));
        }
        let signed = sign_headers(method, &path, &addr, body, &extra);
        let owner_header = if owner_mismatch {
            "x-amz-expected-bucket-owner: 999999999999\r\n"
        } else {
            ""
        };
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nOrigin: https://example.com\r\n{owner_header}Content-Length: {}\r\nConnection: close\r\n\r\n",
            signed.authorization, signed.amz_date, signed.amz_content_sha256, body.len()
        );
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        observer.pause_next_legacy_cors_enrichment(entered_tx, release_rx);
        let wire = tokio::task::spawn_blocking({
            let addr = addr.clone();
            let body = body.to_vec();
            move || send_raw_http_request(&addr, &request, &body)
        });
        entered_rx.await.expect("object tagging response reached CORS enrichment");
        if key == "tagged" {
            frontend.coordinator.delete_object(&crate::coordinator::DeleteObjectRequest {
                object: crate::coordinator::ObjectVersionRequest::from_object(
                    object_request(BUCKET, key),
                    None,
                ),
                bypass_governance: false,
                cond: &server_core::conditional::DeleteCondition::None,
            }).unwrap();
        }
        recreate_contract_bucket(&frontend, BUCKET, TEST_ACCESS_KEY, REPLACEMENT);
        release_tx.send(()).unwrap();
        let response = ContractWireResponse::from_wire(&wire.await.unwrap());
        assert_eq!(response.status, status, "{method} owner_mismatch={owner_mismatch}: {}", response.body);
        assert_eq!(response.headers.get("access-control-allow-origin").map(String::as_str), Some("https://example.com"), "{method} owner_mismatch={owner_mismatch}: {}", response.body);
        assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn tagging_missing_bucket_does_not_acquire_new_bucket_cors() {
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from("tagging-missing-bucket-cors");
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let observer = crate::http::contracts::testing::observe_host(frontend.host_id.as_ref(), |_| {});
    for (bucket, key) in [("absent-bucket-tags", ""), ("absent-object-tags", "/key")] {
        let path = format!("/{bucket}{key}?tagging");
        let signed = sign_headers("GET", &path, &addr, b"", &[("origin", "https://example.com")]);
        let request = format!(
            "GET {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nOrigin: https://example.com\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            signed.authorization, signed.amz_date, signed.amz_content_sha256
        );
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        observer.pause_next_legacy_cors_enrichment(entered_tx, release_rx);
        let wire = tokio::task::spawn_blocking({
            let addr = addr.clone();
            move || send_raw_http_request(&addr, &request, b"")
        });
        entered_rx.await.expect("missing-bucket tagging response reached CORS enrichment");
        create_test_bucket(&frontend, bucket);
        frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
            bucket: bucket_request(bucket),
            config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>",
        }).unwrap();
        release_tx.send(()).unwrap();
        let response = ContractWireResponse::from_wire(&wire.await.unwrap());
        assert_eq!(response.status, 404, "{path}: {}", response.body);
        assert!(response.body.contains("<Code>NoSuchBucket</Code>"), "{path}: {}", response.body);
        assert!(!response.headers.contains_key("access-control-allow-origin"), "{path}: {}", response.body);
        assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn tagging_wrong_region_authentication_keeps_bucket_cors_observation() {
    const ORIGINAL: &str = "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>";
    const REPLACEMENT: &str = "<CORSConfiguration><CORSRule><AllowedOrigin>https://other.example</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>";
    for (scope, suffix) in [("bucket", ""), ("object", "/key")] {
        for exists in [false, true] {
            let tmp = test_util::tempdir();
            let mut frontend = setup_frontend_in_region(tmp.path(), "us-west-2");
            let host = format!("tagging-wrong-region-{scope}-{exists}");
            Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
            let bucket = format!("tagging-region-{scope}-{exists}");
            if exists {
                create_test_bucket(&frontend, &bucket);
                frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
                    bucket: bucket_request(&bucket),
                    config: ORIGINAL,
                }).unwrap();
            }
            let observer = crate::http::contracts::testing::observe_host(&host, |_| {});
            let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
            let path = format!("/{bucket}{suffix}?tagging");
            let signed = sign_headers("GET", &path, &addr, b"", &[("origin", "https://example.com")]);
            let request = format!(
                "GET {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nOrigin: https://example.com\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                signed.authorization, signed.amz_date, signed.amz_content_sha256
            );
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            observer.pause_next_legacy_cors_enrichment(entered_tx, release_rx);
            let wire = tokio::task::spawn_blocking({
                let addr = addr.clone();
                move || send_raw_http_request(&addr, &request, b"")
            });
            entered_rx.await.expect("tagging authentication reached CORS enrichment");
            if exists {
                recreate_contract_bucket(&frontend, &bucket, TEST_ACCESS_KEY, REPLACEMENT);
            } else {
                create_test_bucket(&frontend, &bucket);
                frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
                    bucket: bucket_request(&bucket),
                    config: ORIGINAL,
                }).unwrap();
            }
            release_tx.send(()).unwrap();
            let response = ContractWireResponse::from_wire(&wire.await.unwrap());
            assert_eq!(response.status, 400, "{scope} {exists}: {}", response.body);
            assert!(response.body.contains("<Code>AuthorizationHeaderMalformed</Code>"));
            assert_eq!(
                response.headers.get("access-control-allow-origin").map(String::as_str),
                exists.then_some("https://example.com"),
                "{scope} {exists}"
            );
            assert!(!response.headers.contains_key("x-amz-bucket-region"), "{scope} {exists}");
            assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn tagging_unknown_key_authentication_uses_one_bucket_cors_observation() {
    const ORIGINAL: &str = "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>";
    const REPLACEMENT: &str = "<CORSConfiguration><CORSRule><AllowedOrigin>https://other.example</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>";
    for (scope, suffix) in [("bucket", ""), ("object", "/key")] {
        for exists in [false, true] {
            let tmp = test_util::tempdir();
            let mut frontend = setup_frontend(tmp.path());
            let host = format!("tagging-unknown-key-{scope}-{exists}");
            Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
            let bucket = format!("tagging-unknown-key-{scope}-{exists}");
            if exists {
                create_test_bucket(&frontend, &bucket);
                frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
                    bucket: bucket_request(&bucket),
                    config: ORIGINAL,
                }).unwrap();
            }
            let observer = crate::http::contracts::testing::observe_host(&host, |_| {});
            let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
            let path = format!("/{bucket}{suffix}?tagging");
            let signed = sign_headers("GET", &path, &addr, b"", &[("origin", "https://example.com")]);
            let unknown_authorization = signed.authorization.replacen(TEST_ACCESS_KEY, "UNKNOWN", 1);
            let request = format!(
                "GET {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {unknown_authorization}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nOrigin: https://example.com\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                signed.amz_date, signed.amz_content_sha256
            );
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            observer.pause_next_legacy_cors_enrichment(entered_tx, release_rx);
            let wire = tokio::task::spawn_blocking({
                let addr = addr.clone();
                move || send_raw_http_request(&addr, &request, b"")
            });
            entered_rx.await.expect("unknown-key tagging response reached CORS enrichment");
            if exists {
                recreate_contract_bucket(&frontend, &bucket, TEST_ACCESS_KEY, REPLACEMENT);
            } else {
                create_test_bucket(&frontend, &bucket);
                frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
                    bucket: bucket_request(&bucket),
                    config: ORIGINAL,
                }).unwrap();
            }
            release_tx.send(()).unwrap();
            let response = ContractWireResponse::from_wire(&wire.await.unwrap());
            assert_eq!(response.status, 403, "{scope} {exists}: {}", response.body);
            assert!(response.body.contains("<Code>InvalidAccessKeyId</Code>"), "{scope} {exists}: {}", response.body);
            assert_eq!(response.headers.get("access-control-allow-origin").map(String::as_str), exists.then_some("https://example.com"), "{scope} {exists}");
            assert!(!response.headers.contains_key("x-amz-bucket-region"), "{scope} {exists}");
            assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn tagging_authentication_omits_region_header_without_origin() {
    for (scope, suffix) in [("bucket", ""), ("object", "/key")] {
        for (bucket, exists) in [
            ("tagging-no-origin-existing", true),
            ("tagging-no-origin-111122223333-us-west-2-an", false),
        ] {
            let tmp = test_util::tempdir();
            let frontend = setup_frontend_in_region(tmp.path(), "us-west-2");
            if exists {
                create_test_bucket(&frontend, bucket);
            }
            let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
            let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let read_count = Arc::clone(&reads);
            let _read_hook = storage::test_support::install_bucket_scoped_test_hooks(
                storage::test_support::BucketScopedTestHooks {
                    target: Some(storage::BucketName::try_from(bucket.to_string()).unwrap()),
                    before_bucket_metadata_read: Some(Arc::new(move || {
                        read_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    })),
                    ..Default::default()
                },
            );
            let path = format!("/{bucket}{suffix}?tagging");
            let signed = sign_headers("GET", &path, &addr, b"", &[]);
            let request = format!(
                "GET {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nConnection: close\r\n\r\n",
                signed.authorization, signed.amz_date, signed.amz_content_sha256
            );
            let response = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, b""));
            assert_eq!(response.status, 400, "{scope} {bucket}: {}", response.body);
            assert!(response.body.contains("<Code>AuthorizationHeaderMalformed</Code>"));
            assert!(!response.headers.contains_key("x-amz-bucket-region"), "{scope} {bucket}");
            assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0, "{scope} {bucket}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_active_admission_signature_failure_keeps_cors_and_complete_diagnostics() {
    const HOST_ID: &str = "contract-cors-signature";
    const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST_ID);
    create_test_bucket(&frontend, "contract-bucket");
    configure_contract_cors(&frontend);
    let (tx, rx) = std::sync::mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(HOST_ID, move |observation| {
        let _ = tx.send(observation);
    });
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let path = "/contract-bucket/key";
    let signed = sign_headers("GET", path, &addr, b"", &[]);
    let (prefix, original_signature) = signed.authorization.rsplit_once("Signature=").unwrap();
    let mut bad_signature = original_signature.to_string();
    let last = if bad_signature.ends_with('0') {
        "1"
    } else {
        "0"
    };
    bad_signature.replace_range(bad_signature.len() - 1.., last);
    let request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {prefix}Signature={bad_signature}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {EMPTY_SHA256}\r\nOrigin: https://example.com\r\nConnection: close\r\n\r\n", signed.amz_date);
    let raw = send_raw_http_request(&addr, &request, b"");
    let response = ContractWireResponse::from_wire(&raw);
    assert_eq!(response.status, 403);
    assert_active_contract_cors(&response);
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 1);
    // The expected canonical form is handwritten from this client's signed
    // fields. Only SHA-256/hex primitives are used, never the server's canonical
    // request builder, diagnostics object, or XML formatter.
    let canonical = format!("GET\n/contract-bucket/key\n\nhost:{addr}\nx-amz-content-sha256:{EMPTY_SHA256}\nx-amz-date:{}\n\nhost;x-amz-content-sha256;x-amz-date\n{EMPTY_SHA256}", signed.amz_date);
    let canonical_hash =
        hex_encode(aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, canonical.as_bytes()).as_ref());
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{}/us-east-1/s3/aws4_request\n{canonical_hash}",
        signed.amz_date,
        &signed.amz_date[..8]
    );
    let request_id = response.headers.get("x-amz-request-id").unwrap();
    assert_eq!(
        response.headers.get("x-amz-id-2").map(String::as_str),
        Some(HOST_ID)
    );
    assert_eq!(response.body, format!(concat!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>SignatureDoesNotMatch</Code>",
        "<Message>The request signature we calculated does not match the signature you provided. Check your key and signing method.</Message>",
        "<AWSAccessKeyId>AKID</AWSAccessKeyId><StringToSign>{string_to_sign}</StringToSign>",
        "<SignatureProvided>{bad_signature}</SignatureProvided><StringToSignBytes>{sign_octets}</StringToSignBytes>",
        "<CanonicalRequest>{canonical}</CanonicalRequest><CanonicalRequestBytes>{canonical_octets}</CanonicalRequestBytes>",
        "<RequestId>{request_id}</RequestId><HostId>contract-cors-signature</HostId></Error>"
    ), string_to_sign = string_to_sign, bad_signature = bad_signature, sign_octets = contract_expected_octets(&string_to_sign),
        canonical = canonical, canonical_octets = contract_expected_octets(&canonical), request_id = request_id));
    let observation = rx.try_recv().expect("actual authentication mapping");
    assert_eq!(observation.profile, "Get { conditional: false }");
    assert_eq!(observation.stage, "Authentication");
    assert_eq!(
        observation.identity,
        "Auth(SignatureMismatchWithDiagnostics)"
    );
    assert_eq!(observation.channel, "OrdinaryXml");
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_first_record_corruption_keeps_admitted_cors_but_not_object_headers() {
    const HOST_ID: &str = "contract-cors-preflight";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST_ID);
    create_test_bucket(&frontend, "contract-bucket");
    configure_contract_cors(&frontend);
    let payload = vec![b'x'; 2 * argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN + 37];
    put_test_object(&frontend, "contract-bucket", "key", &payload);
    let snapshot = frontend
        .test_storage_cluster
        .test_capture_object_payload(
            &storage::BucketName::try_from("contract-bucket".to_string()).unwrap(),
            &storage::ObjectKey::try_from("key".to_string()).unwrap(),
            s3_types::VersionId::Null,
        )
        .unwrap();
    let parity = storage::test_support::inject_object_payload_first_segment_parity_loss(
        &frontend.test_storage_cluster,
        &snapshot,
    )
    .unwrap();
    let record = storage::test_support::inject_object_payload_first_record_failure(
        &frontend.test_storage_cluster,
        &snapshot,
    )
    .unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(HOST_ID, move |observation| {
        let _ = tx.send(observation);
    });
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let signed = sign_headers("GET", "/contract-bucket/key", &addr, b"", &[]);
    let request = format!("GET /contract-bucket/key HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nOrigin: https://example.com\r\nConnection: close\r\n\r\n", signed.authorization, signed.amz_date, signed.amz_content_sha256);
    let before = observability::metrics_snapshot();
    let raw = send_raw_http_request(&addr, &request, b"");
    let after = observability::metrics_snapshot();
    let response = ContractWireResponse::from_wire(&raw);
    assert_eq!(response.status, 500);
    assert_active_contract_cors(&response);
    assert_eq!(
        response.headers.get("content-type").map(String::as_str),
        Some("application/xml")
    );
    assert_eq!(
        response.headers.get("x-amz-id-2").map(String::as_str),
        Some(HOST_ID)
    );
    let request_id = response.headers.get("x-amz-request-id").unwrap();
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
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
    assert_eq!(
        after.payload_read_decrypted_bytes_total - before.payload_read_decrypted_bytes_total,
        0
    );
    assert!(storage::test_support::object_payload_shard_faults_remain(
        &frontend.test_storage_cluster,
        &parity
    )
    .unwrap());
    assert!(storage::test_support::object_payload_shard_faults_remain(
        &frontend.test_storage_cluster,
        &record
    )
    .unwrap());
    let observation = rx.try_recv().expect("actual first-read mapping");
    assert_eq!(observation.profile, "Get { conditional: false }");
    assert_eq!(observation.stage, "OutgoingPreflight");
    // Corruption retains its opaque ObjectRead source; it is not invented
    // pressure or an optimistic-publication conflict.
    assert_eq!(observation.identity, "Xml(ObjectReadInternal)");
    assert_eq!(observation.channel, "OrdinaryXml");
}

#[test]
fn scoped_zero_read_budget_is_not_an_eof_proof_or_successful_get() {
    let tmp = test_util::tempdir();
    let frontend = setup_frontend(tmp.path());
    create_test_bucket(&frontend, "contract-bucket");
    put_test_object(&frontend, "contract-bucket", "key", b"nonempty payload");
    let signed = sign_headers("GET", "/contract-bucket/key", "localhost", b"", &[]);
    let request = make_s3req(
        "GET",
        "/contract-bucket/key",
        &[
            ("host", "localhost"),
            ("authorization", &signed.authorization),
            ("x-amz-date", &signed.amz_date),
            ("x-amz-content-sha256", &signed.amz_content_sha256),
        ],
    );
    let response = frontend.handle_s3_request(request);
    assert_eq!(response.status_code, 200);
    let response = crate::http::contracts::prime(response, 0);
    assert_eq!(response.status_code, 500);
    assert!(
        response.stream.is_none(),
        "opaque error is fully serialized"
    );
    assert!(!response
        .headers
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("etag")));
    let observation = response
        .owner()
        .mapped_failure()
        .unwrap()
        .test_observation();
    assert_eq!(observation.profile, "Get { conditional: false }");
    assert_eq!(observation.stage, "OutgoingPreflight");
    assert_eq!(observation.identity, "Xml(Internal)");
    assert_eq!(observation.channel, "OrdinaryXml");
}

#[derive(Clone, Copy, Debug)]
enum BufferedCorsRequest {
    MissingGet,
    FullGet,
    RangeGet,
    PartGet,
    Put,
}

async fn assert_buffered_cors_survives_bucket_recreation(
    operation: BufferedCorsRequest,
    wrong_owner: bool,
) {
    const BUCKET: &str = "contract-bucket";
    let host = format!("contract-buffered-cors-recreation-{operation:?}-{wrong_owner}");
    let method = if matches!(operation, BufferedCorsRequest::Put) { "PUT" } else { "GET" };
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
    create_test_bucket(&frontend, BUCKET);
    if matches!(operation, BufferedCorsRequest::FullGet | BufferedCorsRequest::RangeGet | BufferedCorsRequest::PartGet) {
        put_test_object(&frontend, BUCKET, "read-object", b"");
    }
    let original_config = format!(
        "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>{method}</AllowedMethod></CORSRule></CORSConfiguration>"
    );
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: bucket_request(BUCKET),
        config: &original_config,
    }).unwrap();

    let observer = crate::http::contracts::testing::observe_host(&host, |_| {});
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let (finished_tx, _finished_rx) = tokio::sync::oneshot::channel();
    observer.pause_next_cors_lookup(entered_tx, release_rx, finished_tx);

    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let mut signed_headers = if wrong_owner {
        vec![
            ("origin", "https://example.com"),
            ("x-amz-expected-bucket-owner", "999999999999"),
        ]
    } else {
        vec![("origin", "https://example.com")]
    };
    if matches!(operation, BufferedCorsRequest::RangeGet) {
        signed_headers.push(("range", "bytes=-1"));
    }
    let worker = if method == "GET" {
        let path = match operation {
            BufferedCorsRequest::MissingGet => "/contract-bucket/absent",
            BufferedCorsRequest::FullGet | BufferedCorsRequest::RangeGet => "/contract-bucket/read-object",
            BufferedCorsRequest::PartGet => "/contract-bucket/read-object?partNumber=1",
            BufferedCorsRequest::Put => unreachable!(),
        };
        let signed = sign_headers(
            "GET",
            path,
            &addr,
            b"",
            &signed_headers,
        );
        let owner_header = if wrong_owner {
            "x-amz-expected-bucket-owner: 999999999999\r\n"
        } else {
            ""
        };
        let range_header = if matches!(operation, BufferedCorsRequest::RangeGet) {
            "Range: bytes=-1\r\n"
        } else {
            ""
        };
        let request = format!(
            "GET {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nOrigin: https://example.com\r\n{owner_header}{range_header}Connection: close\r\n\r\n",
            signed.authorization, signed.amz_date, signed.amz_content_sha256
        );
        std::thread::spawn(move || {
            let raw = send_raw_http_request(&addr, &request, b"");
            let response = ContractWireResponse::from_wire(&raw);
            (
                response.status,
                response.headers.get("access-control-allow-origin").cloned(),
            )
        })
    } else {
        let signed = sign_headers(
            "PUT",
            "/contract-bucket/new-object",
            "localhost",
            b"",
            &signed_headers,
        );
        let worker_frontend = Arc::clone(&frontend);
        std::thread::spawn(move || {
            let mut headers = vec![
                    ("host", "localhost"),
                    ("authorization", &signed.authorization),
                    ("x-amz-date", &signed.amz_date),
                    ("x-amz-content-sha256", &signed.amz_content_sha256),
                    ("origin", "https://example.com"),
                    ("content-length", "0"),
                ];
            if wrong_owner {
                headers.push(("x-amz-expected-bucket-owner", "999999999999"));
            }
            let request = make_s3req("PUT", "/contract-bucket/new-object", &headers);
            let dispatched = worker_frontend.handle_s3_request(request);
            let response = s3_response_to_hyper(
                dispatched,
                None,
                8192,
                crate::http::ResponseFailureDiagnostics::new(false, false),
            );
            (
                response.status().as_u16(),
                response
                    .headers()
                    .get("access-control-allow-origin")
                    .map(|value| value.to_str().unwrap().to_owned()),
            )
        })
    };
    entered_rx.await.expect("buffered CORS enrichment");
    if matches!(operation, BufferedCorsRequest::Put) && !wrong_owner {
        frontend.coordinator.delete_object(&crate::coordinator::DeleteObjectRequest {
            object: crate::coordinator::ObjectVersionRequest::from_object(
                object_request(BUCKET, "new-object"),
                None,
            ),
            bypass_governance: false,
            cond: &server_core::conditional::DeleteCondition::None,
        }).unwrap();
    }
    if matches!(operation, BufferedCorsRequest::FullGet | BufferedCorsRequest::RangeGet | BufferedCorsRequest::PartGet) {
        frontend.coordinator.delete_object(&crate::coordinator::DeleteObjectRequest {
            object: crate::coordinator::ObjectVersionRequest::from_object(
                object_request(BUCKET, "read-object"),
                None,
            ),
            bypass_governance: false,
            cond: &server_core::conditional::DeleteCondition::None,
        }).unwrap();
    }

    recreate_contract_bucket(
        &frontend,
        BUCKET,
        TEST_ACCESS_KEY,
        "<CORSConfiguration><CORSRule><AllowedOrigin>https://replacement.example</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>",
    );

    release_tx.send(()).unwrap();
    let (status, cors) = worker.join().unwrap();
    assert_eq!(
        status,
        if wrong_owner {
            403
        } else {
            match operation {
                BufferedCorsRequest::MissingGet => 404,
                BufferedCorsRequest::FullGet | BufferedCorsRequest::Put => 200,
                BufferedCorsRequest::RangeGet | BufferedCorsRequest::PartGet => 200,
            }
        }
    );
    assert_eq!(cors.as_deref(), Some("https://example.com"));
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
}


#[tokio::test(flavor = "multi_thread")]
async fn buffered_get_keeps_original_cors_after_bucket_recreation() {
    assert_buffered_cors_survives_bucket_recreation(BufferedCorsRequest::MissingGet, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn buffered_put_keeps_original_cors_after_bucket_recreation() {
    assert_buffered_cors_survives_bucket_recreation(BufferedCorsRequest::Put, false).await;
}


#[tokio::test(flavor = "multi_thread")]
async fn buffered_get_owner_rejection_keeps_original_cors_after_recreation() {
    assert_buffered_cors_survives_bucket_recreation(BufferedCorsRequest::MissingGet, true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn buffered_put_owner_rejection_keeps_original_cors_after_recreation() {
    assert_buffered_cors_survives_bucket_recreation(BufferedCorsRequest::Put, true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn buffered_full_get_keeps_snapshot_cors_after_recreation() {
    assert_buffered_cors_survives_bucket_recreation(BufferedCorsRequest::FullGet, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn buffered_range_get_keeps_snapshot_cors_after_recreation() {
    assert_buffered_cors_survives_bucket_recreation(BufferedCorsRequest::RangeGet, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn buffered_part_get_keeps_snapshot_cors_after_recreation() {
    assert_buffered_cors_survives_bucket_recreation(BufferedCorsRequest::PartGet, false).await;
}

#[derive(Clone, Copy, Debug)]
enum StreamingCorsCase {
    Single,
    Promoted,
    BodyRejected,
    OwnerRejected,
    MissingBucket,
    AuthenticationRejected,
    WrongRegionMissing,
    WrongRegionExisting,
}

async fn assert_streaming_put_cors_at_dispatch(case: StreamingCorsCase) {
    const BUCKET: &str = "contract-bucket";
    const KEY: &str = "streamed-object";
    let host = format!("contract-streaming-cors-{case:?}");
    let tmp = test_util::tempdir();
    let mut frontend = if matches!(case, StreamingCorsCase::WrongRegionMissing | StreamingCorsCase::WrongRegionExisting) {
        setup_frontend_in_region(tmp.path(), "us-west-2")
    } else {
        setup_frontend(tmp.path())
    };
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
    if !matches!(case, StreamingCorsCase::MissingBucket | StreamingCorsCase::WrongRegionMissing) {
        create_test_bucket(&frontend, BUCKET);
        frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
            bucket: bucket_request(BUCKET),
            config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
        }).unwrap();
    }
    let observer = crate::http::contracts::testing::observe_host(&host, |_| {});
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    observer.pause_next_cors_enrichment(entered_tx, release_rx);

    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let body = if matches!(case, StreamingCorsCase::Promoted) {
        vec![b'x'; storage::INTERNAL_SEGMENT_SIZE + 1]
    } else if matches!(case, StreamingCorsCase::BodyRejected) {
        b"world".to_vec()
    } else {
        Vec::new()
    };
    let claimed_body: &[u8] = if matches!(case, StreamingCorsCase::BodyRejected) {
        b"hello"
    } else {
        &body
    };
    let mut signed_headers = vec![("origin", "https://example.com")];
    if matches!(case, StreamingCorsCase::OwnerRejected) {
        signed_headers.push(("x-amz-expected-bucket-owner", "999999999999"));
    }
    let path = format!("/{BUCKET}/{KEY}");
    let mut signed = sign_headers("PUT", &path, &addr, claimed_body, &signed_headers);
    if matches!(case, StreamingCorsCase::AuthenticationRejected) {
        let last = signed.authorization.pop().unwrap();
        signed.authorization.push(if last == '0' { '1' } else { '0' });
    }
    let owner_header = if matches!(case, StreamingCorsCase::OwnerRejected) {
        "x-amz-expected-bucket-owner: 999999999999\r\n"
    } else {
        ""
    };
    let request = format!(
        "PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nOrigin: https://example.com\r\n{owner_header}Content-Length: {}\r\nConnection: close\r\n\r\n",
        signed.authorization, signed.amz_date, signed.amz_content_sha256, body.len()
    );
    let worker = std::thread::spawn(move || {
        ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, &body))
    });

    entered_rx.await.expect("streaming response reached CORS enrichment");
    match case {
        StreamingCorsCase::Single | StreamingCorsCase::Promoted => {
            frontend.coordinator.delete_object(&crate::coordinator::DeleteObjectRequest {
                object: crate::coordinator::ObjectVersionRequest::from_object(
                    object_request(BUCKET, KEY),
                    None,
                ),
                bypass_governance: false,
                cond: &server_core::conditional::DeleteCondition::None,
            }).unwrap();
        }
        StreamingCorsCase::BodyRejected
        | StreamingCorsCase::OwnerRejected
        | StreamingCorsCase::MissingBucket
        | StreamingCorsCase::AuthenticationRejected
        | StreamingCorsCase::WrongRegionMissing
        | StreamingCorsCase::WrongRegionExisting => {}
    }
    if matches!(case, StreamingCorsCase::MissingBucket | StreamingCorsCase::WrongRegionMissing) {
        create_test_bucket(&frontend, BUCKET);
        frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
            bucket: bucket_request(BUCKET),
            config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
        }).unwrap();
    } else {
        recreate_contract_bucket(
            &frontend,
            BUCKET,
            TEST_ACCESS_KEY,
            "<CORSConfiguration><CORSRule><AllowedOrigin>https://replacement.example</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
        );
    }
    release_tx.send(()).unwrap();
    let response = worker.join().unwrap();
    let (status, origin, lookups) = match case {
        StreamingCorsCase::Single | StreamingCorsCase::Promoted => (200, Some("https://example.com"), 0),
        StreamingCorsCase::BodyRejected => (400, Some("https://example.com"), 0),
        StreamingCorsCase::OwnerRejected => (403, Some("https://example.com"), 0),
        StreamingCorsCase::MissingBucket => (404, None, 0),
        StreamingCorsCase::AuthenticationRejected => (403, None, 1),
        StreamingCorsCase::WrongRegionMissing => (400, None, 0),
        StreamingCorsCase::WrongRegionExisting => (400, Some("https://example.com"), 0),
    };
    assert_eq!(response.status, status, "{case:?}: {}", response.body);
    if matches!(case, StreamingCorsCase::WrongRegionMissing | StreamingCorsCase::WrongRegionExisting) {
        assert!(response.body.contains("<Code>AuthorizationHeaderMalformed</Code>"), "{case:?}: {}", response.body);
        assert_eq!(response.headers.get("x-amz-bucket-region").map(String::as_str),
            matches!(case, StreamingCorsCase::WrongRegionExisting).then_some("us-west-2"));
    }
    assert_eq!(response.headers.get("access-control-allow-origin").map(String::as_str), origin, "{case:?}");
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), lookups, "{case:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn streaming_put_uses_original_bucket_cors_after_recreation() {
    assert_streaming_put_cors_at_dispatch(StreamingCorsCase::Single).await;
    assert_streaming_put_cors_at_dispatch(StreamingCorsCase::Promoted).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn streaming_put_body_and_owner_rejections_keep_snapshot_cors() {
    assert_streaming_put_cors_at_dispatch(StreamingCorsCase::BodyRejected).await;
    assert_streaming_put_cors_at_dispatch(StreamingCorsCase::OwnerRejected).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn streaming_put_early_failures_apply_only_their_available_cors_source() {
    assert_streaming_put_cors_at_dispatch(StreamingCorsCase::MissingBucket).await;
    assert_streaming_put_cors_at_dispatch(StreamingCorsCase::AuthenticationRejected).await;
    assert_streaming_put_cors_at_dispatch(StreamingCorsCase::WrongRegionMissing).await;
    assert_streaming_put_cors_at_dispatch(StreamingCorsCase::WrongRegionExisting).await;
}

async fn assert_buffered_wrong_region_keeps_bucket_observation(method: &str, exists: bool) {
    const BUCKET: &str = "contract-bucket";
    let host = format!("contract-buffered-region-cors-{method}-{exists}");
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend_in_region(tmp.path(), "us-west-2");
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
    if exists {
        create_test_bucket(&frontend, BUCKET);
        frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
            bucket: bucket_request(BUCKET),
            config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
        }).unwrap();
    }
    let observer = crate::http::contracts::testing::observe_host(&host, |_| {});
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let (finished_tx, _finished_rx) = tokio::sync::oneshot::channel();
    observer.pause_next_cors_lookup(entered_tx, release_rx, finished_tx);
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let path = format!("/{BUCKET}/key");
    let signed = sign_headers(method, &path, &addr, b"", &[("origin", "https://example.com")]);
    let content_length = if method == "PUT" { "Content-Length: 0\r\n" } else { "" };
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nOrigin: https://example.com\r\n{content_length}Connection: close\r\n\r\n",
        signed.authorization, signed.amz_date, signed.amz_content_sha256
    );
    let worker = std::thread::spawn(move || {
        ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, b""))
    });
    entered_rx.await.expect("buffered wrong-region response reached CORS enrichment");
    if exists {
        recreate_contract_bucket(
            &frontend,
            BUCKET,
            TEST_ACCESS_KEY,
            "<CORSConfiguration><CORSRule><AllowedOrigin>https://replacement.example</AllowedOrigin><AllowedMethod>GET</AllowedMethod><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
        );
    } else {
        create_test_bucket(&frontend, BUCKET);
        frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
            bucket: bucket_request(BUCKET),
            config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
        }).unwrap();
    }
    release_tx.send(()).unwrap();
    let response = worker.join().unwrap();
    assert_eq!(response.status, 400, "{method} {exists}: {}", response.body);
    assert!(response.body.contains("<Code>AuthorizationHeaderMalformed</Code>"));
    assert_eq!(response.headers.get("x-amz-bucket-region").map(String::as_str), exists.then_some("us-west-2"));
    assert_eq!(response.headers.get("access-control-allow-origin").map(String::as_str), exists.then_some("https://example.com"));
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn buffered_wrong_region_get_keeps_authentication_bucket_evidence() {
    assert_buffered_wrong_region_keeps_bucket_observation("GET", false).await;
    assert_buffered_wrong_region_keeps_bucket_observation("GET", true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn buffered_wrong_region_put_keeps_authentication_bucket_evidence() {
    const BUCKET: &str = "contract-bucket";
    for exists in [false, true] {
        let host = format!("contract-buffered-region-put-cors-{exists}");
        let tmp = test_util::tempdir();
        let mut frontend = setup_frontend_in_region(tmp.path(), "us-west-2");
        Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
        if exists {
            create_test_bucket(&frontend, BUCKET);
            frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
                bucket: bucket_request(BUCKET),
                config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
            }).unwrap();
        }
        let observer = crate::http::contracts::testing::observe_host(&host, |_| {});
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (finished_tx, _finished_rx) = tokio::sync::oneshot::channel();
        observer.pause_next_cors_lookup(entered_tx, release_rx, finished_tx);
        let path = format!("/{BUCKET}/key");
        let signed = sign_headers("PUT", &path, "localhost", b"", &[("origin", "https://example.com")]);
        let headers = [
            ("host", "localhost"),
            ("authorization", signed.authorization.as_str()),
            ("x-amz-date", signed.amz_date.as_str()),
            ("x-amz-content-sha256", signed.amz_content_sha256.as_str()),
            ("origin", "https://example.com"),
            ("content-length", "0"),
        ];
        let request = make_s3req("PUT", &path, &headers);
        let worker_frontend = Arc::clone(&frontend);
        let worker = std::thread::spawn(move || {
            let dispatched = worker_frontend.handle_s3_request(request);
            let response = s3_response_to_hyper(
                dispatched,
                None,
                8192,
                crate::http::ResponseFailureDiagnostics::new(false, false),
            );
            (
                response.status().as_u16(),
                response.headers().get("x-amz-bucket-region").map(|value| value.to_str().unwrap().to_owned()),
                response.headers().get("access-control-allow-origin").map(|value| value.to_str().unwrap().to_owned()),
            )
        });
        entered_rx.await.expect("buffered PUT reached CORS enrichment");
        if exists {
            recreate_contract_bucket(
                &frontend,
                BUCKET,
                TEST_ACCESS_KEY,
                "<CORSConfiguration><CORSRule><AllowedOrigin>https://replacement.example</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
            );
        } else {
            create_test_bucket(&frontend, BUCKET);
            frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
                bucket: bucket_request(BUCKET),
                config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
            }).unwrap();
        }
        release_tx.send(()).unwrap();
        let (status, region, cors) = worker.join().unwrap();
        assert_eq!(status, 400);
        assert_eq!(region.as_deref(), exists.then_some("us-west-2"));
        assert_eq!(cors.as_deref(), exists.then_some("https://example.com"));
        assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
    }
}

async fn assert_wrong_region_survives_failed_cors_observation(
    method: &str,
    account_regional: bool,
) {
    let host = format!("contract-region-cors-stale-route-{method}-{account_regional}");
    let bucket = if account_regional {
        "contract-bucket-111122223333-us-west-2-an"
    } else {
        "contract-bucket"
    };
    let tmp = test_util::tempdir();
    let cluster = open_dynamic_test_storage_cluster(tmp.path());
    let route = test_storage_route_handle(Arc::clone(&cluster));
    let mut frontend = setup_frontend_with_storage_handle_in_region(route, "us-west-2");
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
    if !account_regional {
        create_test_bucket(&frontend, bucket);
    }
    let observer = crate::http::contracts::testing::observe_host(&host, |_| {});
    let observation_count = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&observation_count);
    observer.on_next_region_bucket_observation(move |_| {
        count.fetch_add(1, Ordering::SeqCst);
        cluster.test_store_route_map_validity(
            storage::RouteMapValidity::until_ms(storage::clock::current_time_millis()).unwrap(),
        );
    });
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let path = format!("/{bucket}/key");
    let (request, body) = if method == "STREAMING_PUT" {
        let signed = sign_streaming_headers("PUT", &path, &addr, 0, &[("origin", "https://example.com")]);
        let body = build_signed_chunked_body(&signed, b"");
        (format!(
            "PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nContent-Encoding: aws-chunked\r\nx-amz-decoded-content-length: 0\r\nOrigin: https://example.com\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            signed.authorization, signed.amz_date, signed.amz_content_sha256, body.len()
        ), body)
    } else {
        let signed = sign_headers(method, &path, &addr, b"", &[("origin", "https://example.com")]);
        let content_length = if method == "PUT" { "Content-Length: 0\r\n" } else { "" };
        (format!(
            "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nOrigin: https://example.com\r\n{content_length}Connection: close\r\n\r\n",
            signed.authorization, signed.amz_date, signed.amz_content_sha256
        ), Vec::new())
    };
    let response = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, &body));
    assert_eq!(observation_count.load(Ordering::SeqCst), 1, "{method}");
    assert_eq!(response.status, 400, "{method}: {}", response.body);
    assert!(response.body.contains("<Code>AuthorizationHeaderMalformed</Code>"), "{method}: {}", response.body);
    assert_eq!(
        response.headers.get("x-amz-bucket-region").map(String::as_str),
        None,
        "{method} {account_regional}"
    );
    assert!(!response.headers.contains_key("access-control-allow-origin"));
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn wrong_region_authentication_survives_failed_cors_observation() {
    for method in ["GET", "PUT", "STREAMING_PUT"] {
        assert_wrong_region_survives_failed_cors_observation(method, false).await;
        assert_wrong_region_survives_failed_cors_observation(method, true).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn streaming_prepare_worker_failure_cannot_adopt_replacement_cors() {
    const HOST: &str = "contract-streaming-cors-worker-failure";
    const BUCKET: &str = "contract-bucket";
    const OWNER: &str = "111122223333";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    let mut credentials = auth::CredentialStore::new();
    credentials
        .add(OWNER.to_owned(), auth::SecretKey::new(TEST_SECRET_KEY.to_owned()))
        .unwrap();
    let mutable = Arc::get_mut(&mut frontend).unwrap();
    mutable.host_id = Arc::from(HOST);
    mutable.identity_provider = auth::IdentityProvider::in_memory(credentials).unwrap();
    frontend
        .coordinator
        .create_bucket(&crate::coordinator::CreateBucketRequest {
            name: storage::BucketName::try_from(BUCKET.to_owned()).unwrap(),
            requester: server_core::coordinator::test_helpers::requester(OWNER),
            namespace: s3_types::BucketNamespace::Global,
            acl: crate::coordinator::CreateBucketAcl::DefaultPrivate,
            ownership: crate::coordinator::BucketObjectOwnership::ObjectWriter,
            object_lock_enabled: false,
        })
        .unwrap();
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: cors_bucket_request(BUCKET, OWNER),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
    }).unwrap();
    let observer = crate::http::contracts::testing::observe_host(HOST, |_| {});
    observer.on_next_put_owner_precheck(|_| panic!("injected preparation worker failure"));
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    observer.pause_next_cors_enrichment(entered_tx, release_rx);

    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let path = format!("/{BUCKET}/key");
    let signed = sign_headers(
        "PUT",
        &path,
        &addr,
        b"",
        &[("origin", "https://example.com"), ("x-amz-expected-bucket-owner", OWNER)],
    );
    let authorization = signed.authorization.replace(TEST_ACCESS_KEY, OWNER);
    let request = format!(
        "PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {authorization}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nOrigin: https://example.com\r\nx-amz-expected-bucket-owner: {OWNER}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        signed.amz_date, signed.amz_content_sha256
    );
    let worker = std::thread::spawn(move || {
        ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, b""))
    });
    entered_rx.await.expect("worker failure reached CORS enrichment");
    recreate_contract_bucket(
        &frontend,
        BUCKET,
        OWNER,
        "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
    );
    release_tx.send(()).unwrap();
    let response = worker.join().unwrap();
    assert_eq!(response.status, 500, "{}", response.body);
    assert!(response.body.contains("<Code>InternalError</Code>"));
    assert!(!response.headers.contains_key("access-control-allow-origin"));
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn streaming_put_reservation_release_failure_keeps_snapshot_cors() {
    const BUCKET: &str = "contract-bucket";
    let tmp = test_util::tempdir();
    let frontend = setup_frontend(tmp.path());
    create_test_bucket(&frontend, BUCKET);
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: bucket_request(BUCKET),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
    }).unwrap();
    let fault = frontend
        .test_storage_cluster
        .test_fail_bucket_write_reservation_release();
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let path = format!("/{BUCKET}/streamed-object");
    let signed = sign_headers(
        "PUT",
        &path,
        &addr,
        b"",
        &[("origin", "https://example.com")],
    );
    let request = format!(
        "PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nOrigin: https://example.com\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        signed.authorization, signed.amz_date, signed.amz_content_sha256
    );
    let response = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, b""));
    assert_eq!(response.status, 500, "{}", response.body);
    assert_eq!(
        response.headers.get("access-control-allow-origin").map(String::as_str),
        Some("https://example.com")
    );
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
    assert_eq!(fault.invocation_count(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn cancelled_streaming_put_with_snapshot_cors_has_no_late_lookup() {
    const HOST: &str = "contract-streaming-cors-snapshot-cancel";
    let before = observability::metrics_snapshot().inflight_requests;
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_test_bucket(&frontend, "contract-bucket");
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: bucket_request("contract-bucket"),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
    }).unwrap();
    let observer = crate::http::contracts::testing::observe_host(HOST, |_| {});
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    observer.pause_next_cors_enrichment(entered_tx, release_rx);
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
    let connection = tokio::spawn(async move {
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
    let signed = sign_headers(
        "PUT",
        "/contract-bucket/key",
        "localhost",
        b"",
        &[("origin", "https://example.com")],
    );
    let request = format!(
        "PUT /contract-bucket/key HTTP/1.1\r\nHost: localhost\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nOrigin: https://example.com\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        signed.authorization, signed.amz_date, signed.amz_content_sha256
    );
    tokio::io::AsyncWriteExt::write_all(&mut client, request.as_bytes())
        .await
        .unwrap();
    entered_rx.await.expect("streaming PUT reached snapshot CORS enrichment");
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
    assert_eq!(semaphore.available_permits(), 0);
    connection.abort();
    assert!(connection.await.unwrap_err().is_cancelled());
    assert!(release_tx.send(()).is_err(), "cancelled request retained CORS gate");
    assert_eq!(semaphore.available_permits(), 1);
    assert_eq!(observability::metrics_snapshot().inflight_requests, before);
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn streaming_transport_rejection_before_bucket_acquisition_loads_cors() {
    let tmp = test_util::tempdir();
    let frontend = setup_frontend(tmp.path());
    create_test_bucket(&frontend, "contract-bucket");
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: bucket_request("contract-bucket"),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
    }).unwrap();
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let request = format!(
        "PUT /contract-bucket/key HTTP/1.1\r\nHost: {addr}\r\nx-amz-content-sha256: STREAMING-UNSIGNED-PAYLOAD-TRAILER\r\nContent-Encoding: aws-chunked\r\nx-amz-trailer: x-amz-checksum-crc32\r\nOrigin: https://example.com\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    let response = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, b""));
    assert_eq!(response.status, 411, "{}", response.body);
    assert_eq!(
        response.headers.get("access-control-allow-origin").map(String::as_str),
        Some("https://example.com")
    );
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 1);
}

#[derive(Clone, Copy)]
enum PrecheckBucketChange {
    Recreate,
    Delete,
    DeleteThenValidationFailure,
}

async fn assert_buffered_put_cors_after_owner_precheck_bucket_change(change: PrecheckBucketChange) {
    let host = match change {
        PrecheckBucketChange::Recreate => "contract-put-cors-precheck-recreation",
        PrecheckBucketChange::Delete => "contract-put-cors-precheck-deletion",
        PrecheckBucketChange::DeleteThenValidationFailure => {
            "contract-put-cors-precheck-validation"
        }
    };
    const BUCKET: &str = "contract-bucket";
    const OWNER: &str = "111122223333";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    let mut credentials = auth::CredentialStore::new();
    credentials.add(OWNER.to_owned(), auth::SecretKey::new(TEST_SECRET_KEY.to_owned())).unwrap();
    let mutable_frontend = Arc::get_mut(&mut frontend).unwrap();
    mutable_frontend.host_id = Arc::from(host);
    mutable_frontend.identity_provider = auth::IdentityProvider::in_memory(credentials).unwrap();
    frontend.coordinator.create_bucket(&crate::coordinator::CreateBucketRequest {
        name: storage::BucketName::try_from(BUCKET.to_owned()).unwrap(),
        requester: server_core::coordinator::test_helpers::requester(OWNER),
        namespace: s3_types::BucketNamespace::Global,
        acl: crate::coordinator::CreateBucketAcl::DefaultPrivate,
        ownership: crate::coordinator::BucketObjectOwnership::ObjectWriter,
        object_lock_enabled: false,
    }).unwrap();
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: cors_bucket_request(BUCKET, OWNER),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
    }).unwrap();
    let observer = crate::http::contracts::testing::observe_host(host, |_| {});
    observer.on_next_put_owner_precheck(move |frontend| {
        if matches!(change, PrecheckBucketChange::Delete | PrecheckBucketChange::DeleteThenValidationFailure) {
            frontend.coordinator.delete_bucket(&cors_bucket_request(BUCKET, OWNER)).unwrap();
        } else {
            recreate_contract_bucket(
                frontend,
                BUCKET,
                OWNER,
                "<CORSConfiguration><CORSRule><AllowedOrigin>https://replacement.example</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
            );
        }
    });
    let mut signed_headers = vec![
        ("origin", "https://example.com"),
        ("x-amz-expected-bucket-owner", OWNER),
    ];
    if matches!(change, PrecheckBucketChange::DeleteThenValidationFailure) {
        signed_headers.push(("content-md5", "not-base64"));
    }
    let signed = sign_headers(
        "PUT",
        "/contract-bucket/new-object",
        "localhost",
        b"",
        &signed_headers,
    );
    let authorization = signed.authorization.replace(TEST_ACCESS_KEY, OWNER);
    let mut headers = vec![
        ("host", "localhost"),
        ("authorization", authorization.as_str()),
        ("x-amz-date", &signed.amz_date),
        ("x-amz-content-sha256", &signed.amz_content_sha256),
        ("origin", "https://example.com"),
        ("x-amz-expected-bucket-owner", OWNER),
        ("content-length", "0"),
    ];
    if matches!(change, PrecheckBucketChange::DeleteThenValidationFailure) {
        headers.push(("content-md5", "not-base64"));
    }
    let request = make_s3req("PUT", "/contract-bucket/new-object", &headers);
    let dispatched = frontend.handle_s3_request(request);
    let response = s3_response_to_hyper(
        dispatched,
        None,
        8192,
        crate::http::ResponseFailureDiagnostics::new(false, false),
    );
    assert_eq!(response.status().as_u16(), match change {
        PrecheckBucketChange::Recreate => 200,
        PrecheckBucketChange::Delete => 404,
        PrecheckBucketChange::DeleteThenValidationFailure => 400,
    });
    let expected_origin = if matches!(change, PrecheckBucketChange::DeleteThenValidationFailure) {
        Some("https://example.com")
    } else {
        None
    };
    assert_eq!(response.headers().get("access-control-allow-origin").map(|v| v.to_str().unwrap()), expected_origin);
    assert_eq!(response.headers().get("access-control-allow-credentials").map(|v| v.to_str().unwrap()), expected_origin.map(|_| "true"));
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
    if !matches!(change, PrecheckBucketChange::Recreate) {
        return;
    }
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let signed = sign_headers("GET", "/contract-bucket/new-object", &addr, b"", &[]);
    let authorization = signed.authorization.replace(TEST_ACCESS_KEY, OWNER);
    let request = format!(
        "GET /contract-bucket/new-object HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {authorization}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nConnection: close\r\n\r\n",
        signed.amz_date, signed.amz_content_sha256
    );
    let raw = send_raw_http_request(&addr, &request, b"");
    assert_eq!(ContractWireResponse::from_wire(&raw).status, 200);
}

#[tokio::test(flavor = "multi_thread")]
async fn buffered_put_uses_authorized_bucket_cors_after_owner_precheck_recreation() {
    assert_buffered_put_cors_after_owner_precheck_bucket_change(PrecheckBucketChange::Recreate).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn buffered_put_omits_deleted_bucket_cors_after_owner_precheck() {
    assert_buffered_put_cors_after_owner_precheck_bucket_change(PrecheckBucketChange::Delete).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn buffered_put_pre_authorization_rejection_keeps_precheck_cors() {
    assert_buffered_put_cors_after_owner_precheck_bucket_change(PrecheckBucketChange::DeleteThenValidationFailure).await;
}

async fn assert_missing_bucket_cannot_adopt_new_cors(method: &str) {
    const HOST: &str = "contract-missing-bucket-cors-recreation";
    const BUCKET: &str = "contract-bucket";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    let observer = crate::http::contracts::testing::observe_host(HOST, |_| {});
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let (finished_tx, _finished_rx) = tokio::sync::oneshot::channel();
    observer.pause_next_cors_lookup(entered_tx, release_rx, finished_tx);
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let worker = if method == "GET" {
        let signed = sign_headers("GET", "/contract-bucket/key", &addr, b"", &[("origin", "https://example.com")]);
        let request = format!(
            "GET /contract-bucket/key HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nOrigin: https://example.com\r\nConnection: close\r\n\r\n",
            signed.authorization, signed.amz_date, signed.amz_content_sha256
        );
        std::thread::spawn(move || {
            let raw = send_raw_http_request(&addr, &request, b"");
            let response = ContractWireResponse::from_wire(&raw);
            (response.status, response.headers.get("access-control-allow-origin").cloned())
        })
    } else {
        let signed = sign_headers("PUT", "/contract-bucket/key", "localhost", b"", &[("origin", "https://example.com")]);
        let worker_frontend = Arc::clone(&frontend);
        std::thread::spawn(move || {
            let headers = [
                ("host", "localhost"),
                ("authorization", &signed.authorization),
                ("x-amz-date", &signed.amz_date),
                ("x-amz-content-sha256", &signed.amz_content_sha256),
                ("origin", "https://example.com"),
                ("content-length", "0"),
            ];
            let request = make_s3req("PUT", "/contract-bucket/key", &headers);
            let dispatched = worker_frontend.handle_s3_request(request);
            let response = s3_response_to_hyper(dispatched, None, 8192, crate::http::ResponseFailureDiagnostics::new(false, false));
            (response.status().as_u16(), response.headers().get("access-control-allow-origin").map(|v| v.to_str().unwrap().to_owned()))
        })
    };
    entered_rx.await.expect("buffered CORS enrichment");
    create_test_bucket(&frontend, BUCKET);
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: bucket_request(BUCKET),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
    }).unwrap();
    release_tx.send(()).unwrap();
    let (status, cors) = worker.join().unwrap();
    assert_eq!(status, 404);
    assert!(cors.is_none(), "{method} returned CORS {cors:?} with {} late lookups", frontend.test_actual_cors_metadata_lookup_count());
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn buffered_get_missing_bucket_cannot_adopt_new_cors() {
    assert_missing_bucket_cannot_adopt_new_cors("GET").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn buffered_put_missing_bucket_cannot_adopt_new_cors() {
    assert_missing_bucket_cannot_adopt_new_cors("PUT").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_part_uses_authorization_bucket_cors_after_recreation() {
    const HOST: &str = "contract-upload-part-cors-snapshot";
    const BUCKET: &str = "contract-bucket";
    const KEY: &str = "part-object";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    let upload_id = create_test_bucket_and_upload(&frontend, BUCKET, KEY);
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: bucket_request(BUCKET),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
    }).unwrap();
    let observer = crate::http::contracts::testing::observe_host(HOST, |_| {});
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    observer.pause_next_cors_enrichment(entered_tx, release_rx);
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let path = format!("/{BUCKET}/{KEY}?partNumber=1&uploadId={upload_id}");
    let body = b"part payload";
    let signed = sign_headers("PUT", &path, &addr, body, &[("origin", "https://example.com")]);
    let request = format!(
        "PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nOrigin: https://example.com\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        signed.authorization, signed.amz_date, signed.amz_content_sha256, body.len()
    );
    let worker = std::thread::spawn(move || {
        ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, body))
    });
    entered_rx.await.expect("UploadPart reached CORS enrichment");
    frontend.coordinator.abort_multipart_upload(&crate::coordinator::MultipartObjectRequest::new(
        storage::BucketName::try_from(BUCKET.to_owned()).unwrap(),
        storage::ObjectKey::try_from(KEY.to_owned()).unwrap(),
        storage::UploadId::try_from(upload_id).unwrap(),
        server_core::coordinator::test_helpers::requester(TEST_ACCESS_KEY),
        None,
    )).unwrap();
    recreate_contract_bucket(
        &frontend,
        BUCKET,
        TEST_ACCESS_KEY,
        "<CORSConfiguration><CORSRule><AllowedOrigin>https://replacement.example</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
    );
    release_tx.send(()).unwrap();
    let response = worker.join().unwrap();
    assert_eq!(response.status, 200, "{}", response.body);
    assert_eq!(response.headers.get("access-control-allow-origin").map(String::as_str), Some("https://example.com"));
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn post_object_uses_authorization_bucket_cors_after_recreation() {
    const HOST: &str = "contract-post-object-cors-snapshot";
    const BUCKET: &str = "contract-bucket";
    const KEY: &str = "post-object";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_test_bucket(&frontend, BUCKET);
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: bucket_request(BUCKET),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>POST</AllowedMethod></CORSRule></CORSConfiguration>",
    }).unwrap();
    let observer = crate::http::contracts::testing::observe_host(HOST, |_| {});
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    observer.pause_next_cors_enrichment(entered_tx, release_rx);
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let fields = sign_post_policy_fields(BUCKET, KEY, &[], &[]);
    let (content_type, prefix, suffix) = build_streaming_multipart_parts(&fields, "upload.txt");
    let mut body = prefix;
    body.extend_from_slice(b"post payload");
    body.extend_from_slice(&suffix);
    let request = format!(
        "POST /{BUCKET} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: {content_type}\r\nOrigin: https://example.com\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let worker = std::thread::spawn(move || {
        ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, &body))
    });
    entered_rx.await.expect("POST Object reached CORS enrichment");
    frontend.coordinator.delete_object(&crate::coordinator::DeleteObjectRequest {
        object: crate::coordinator::ObjectVersionRequest::from_object(
            object_request(BUCKET, KEY),
            None,
        ),
        bypass_governance: false,
        cond: &server_core::conditional::DeleteCondition::None,
    }).unwrap();
    recreate_contract_bucket(
        &frontend,
        BUCKET,
        TEST_ACCESS_KEY,
        "<CORSConfiguration><CORSRule><AllowedOrigin>https://replacement.example</AllowedOrigin><AllowedMethod>POST</AllowedMethod></CORSRule></CORSConfiguration>",
    );
    release_tx.send(()).unwrap();
    let response = worker.join().unwrap();
    assert_eq!(response.status, 204, "{}", response.body);
    assert_eq!(response.headers.get("access-control-allow-origin").map(String::as_str), Some("https://example.com"));
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_part_bad_digest_keeps_authorization_bucket_cors() {
    const HOST: &str = "contract-upload-part-cors-bad-digest";
    const BUCKET: &str = "contract-bucket";
    const KEY: &str = "part-object";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    let upload_id = create_test_bucket_and_upload(&frontend, BUCKET, KEY);
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: bucket_request(BUCKET),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
    }).unwrap();
    let observer = crate::http::contracts::testing::observe_host(HOST, |_| {});
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    observer.pause_next_cors_enrichment(entered_tx, release_rx);
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let path = format!("/{BUCKET}/{KEY}?partNumber=1&uploadId={upload_id}");
    let body = b"part payload";
    let checksum = "AAAAAA==";
    let signed = sign_headers("PUT", &path, &addr, body, &[("origin", "https://example.com"), ("x-amz-checksum-crc32", checksum)]);
    let request = format!(
        "PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nx-amz-checksum-crc32: {checksum}\r\nOrigin: https://example.com\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        signed.authorization, signed.amz_date, signed.amz_content_sha256, body.len()
    );
    let worker = std::thread::spawn(move || {
        ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, body))
    });
    entered_rx.await.expect("UploadPart reached CORS enrichment");
    frontend.coordinator.abort_multipart_upload(&crate::coordinator::MultipartObjectRequest::new(
        storage::BucketName::try_from(BUCKET.to_owned()).unwrap(),
        storage::ObjectKey::try_from(KEY.to_owned()).unwrap(),
        storage::UploadId::try_from(upload_id).unwrap(),
        server_core::coordinator::test_helpers::requester(TEST_ACCESS_KEY),
        None,
    )).unwrap();
    recreate_contract_bucket(
        &frontend,
        BUCKET,
        TEST_ACCESS_KEY,
        "<CORSConfiguration><CORSRule><AllowedOrigin>https://replacement.example</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
    );
    release_tx.send(()).unwrap();
    let response = worker.join().unwrap();
    assert_eq!(response.status, 400, "{}", response.body);
    assert!(response.body.contains("<Code>BadDigest</Code>"), "{}", response.body);
    assert_eq!(response.headers.get("access-control-allow-origin").map(String::as_str), Some("https://example.com"));
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn post_object_incomplete_body_keeps_authorization_bucket_cors() {
    const HOST: &str = "contract-post-object-cors-incomplete-body";
    const BUCKET: &str = "contract-bucket";
    const KEY: &str = "post-object";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_test_bucket(&frontend, BUCKET);
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: bucket_request(BUCKET),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>POST</AllowedMethod></CORSRule></CORSConfiguration>",
    }).unwrap();
    let observer = crate::http::contracts::testing::observe_host(HOST, |_| {});
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    observer.pause_next_cors_enrichment(entered_tx, release_rx);
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let fields = sign_post_policy_fields(BUCKET, KEY, &[], &[]);
    let (content_type, mut body, _suffix) = build_streaming_multipart_parts(&fields, "upload.txt");
    body.extend_from_slice(b"post payload");
    let request = format!(
        "POST /{BUCKET} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: {content_type}\r\nOrigin: https://example.com\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let worker = std::thread::spawn(move || {
        ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, &body))
    });
    entered_rx.await.expect("POST Object reached CORS enrichment");
    recreate_contract_bucket(
        &frontend,
        BUCKET,
        TEST_ACCESS_KEY,
        "<CORSConfiguration><CORSRule><AllowedOrigin>https://replacement.example</AllowedOrigin><AllowedMethod>POST</AllowedMethod></CORSRule></CORSConfiguration>",
    );
    release_tx.send(()).unwrap();
    let response = worker.join().unwrap();
    assert_eq!(response.status, 400, "{}", response.body);
    assert!(response.body.contains("<Code>IncompleteBody</Code>"), "{}", response.body);
    assert_eq!(response.headers.get("access-control-allow-origin").map(String::as_str), Some("https://example.com"));
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn post_object_session_install_failure_keeps_authorization_bucket_cors() {
    const BUCKET: &str = "contract-bucket";
    let tmp = test_util::tempdir();
    let cluster = open_dynamic_test_storage_cluster(tmp.path());
    let frontend = setup_frontend_with_storage_handle(test_storage_route_handle(Arc::clone(&cluster)));
    create_test_bucket(&frontend, BUCKET);
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: bucket_request(BUCKET),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>POST</AllowedMethod></CORSRule></CORSConfiguration>",
    }).unwrap();
    let expired_route = Arc::clone(&cluster);
    let _hook = storage::test_support::StorageClusterSchedulingTestSupport::test_install_before_stream_put_create_pending_install_hook(
        cluster.as_ref(),
        Arc::new(move || {
            expired_route.test_store_route_map_validity(
                storage::RouteMapValidity::until_ms(storage::clock::current_time_millis()).unwrap(),
            );
        }),
    );
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let fields = sign_post_policy_fields(BUCKET, "key", &[], &[]);
    let (content_type, mut body, suffix) = build_streaming_multipart_parts(&fields, "upload.txt");
    body.extend_from_slice(b"payload");
    body.extend_from_slice(&suffix);
    let request = format!(
        "POST /{BUCKET} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: {content_type}\r\nOrigin: https://example.com\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let response = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, &body));
    assert_eq!(response.status, 503, "{}", response.body);
    assert!(response.body.contains("<Code>SlowDown</Code>"), "{}", response.body);
    assert_eq!(response.headers.get("access-control-allow-origin").map(String::as_str), Some("https://example.com"));
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn post_object_missing_bucket_cannot_adopt_new_cors() {
    const HOST: &str = "contract-post-object-cors-missing-bucket";
    const BUCKET: &str = "contract-bucket";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    let observer = crate::http::contracts::testing::observe_host(HOST, |_| {});
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    observer.pause_next_cors_enrichment(entered_tx, release_rx);
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let fields = sign_post_policy_fields(BUCKET, "key", &[], &[]);
    let (content_type, mut body, suffix) = build_streaming_multipart_parts(&fields, "upload.txt");
    body.extend_from_slice(b"payload");
    body.extend_from_slice(&suffix);
    let request = format!(
        "POST /{BUCKET} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: {content_type}\r\nOrigin: https://example.com\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let worker = std::thread::spawn(move || {
        ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, &body))
    });
    entered_rx.await.expect("POST Object reached CORS enrichment");
    create_test_bucket(&frontend, BUCKET);
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: bucket_request(BUCKET),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>POST</AllowedMethod></CORSRule></CORSConfiguration>",
    }).unwrap();
    release_tx.send(()).unwrap();
    let response = worker.join().unwrap();
    assert_eq!(response.status, 404, "{}", response.body);
    assert!(
        !response.headers.contains_key("access-control-allow-origin"),
        "body={}, headers={:?}, late_lookups={}",
        response.body,
        response.headers,
        frontend.test_actual_cors_metadata_lookup_count()
    );
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_part_missing_bucket_cannot_adopt_new_cors() {
    const HOST: &str = "contract-upload-part-cors-missing-bucket";
    const BUCKET: &str = "contract-bucket";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    let upload_id = create_test_bucket_and_upload(&frontend, BUCKET, "key");
    frontend.coordinator.abort_multipart_upload(&crate::coordinator::MultipartObjectRequest::new(
        storage::BucketName::try_from(BUCKET.to_owned()).unwrap(),
        storage::ObjectKey::try_from("key".to_owned()).unwrap(),
        storage::UploadId::try_from(upload_id.clone()).unwrap(),
        server_core::coordinator::test_helpers::requester(TEST_ACCESS_KEY),
        None,
    )).unwrap();
    frontend.coordinator.delete_bucket(&bucket_request(BUCKET)).unwrap();
    let observer = crate::http::contracts::testing::observe_host(HOST, |_| {});
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    observer.pause_next_cors_enrichment(entered_tx, release_rx);
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let path = format!("/{BUCKET}/key?partNumber=1&uploadId={upload_id}");
    let body = b"payload";
    let plain_signed = sign_headers("PUT", &path, &addr, body, &[]);
    let plain_request = format!(
        "PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        plain_signed.authorization, plain_signed.amz_date, plain_signed.amz_content_sha256, body.len()
    );
    let plain = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &plain_request, body));
    assert_eq!(plain.status, 404, "{}", plain.body);
    assert!(plain.body.contains("<Code>NoSuchBucket</Code>"), "{}", plain.body);
    let signed = sign_headers("PUT", &path, &addr, body, &[("origin", "https://example.com")]);
    let request = format!(
        "PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nOrigin: https://example.com\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        signed.authorization, signed.amz_date, signed.amz_content_sha256, body.len()
    );
    let worker = std::thread::spawn(move || {
        ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, body))
    });
    entered_rx.await.expect("UploadPart reached CORS enrichment");
    create_test_bucket(&frontend, BUCKET);
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: bucket_request(BUCKET),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
    }).unwrap();
    release_tx.send(()).unwrap();
    let response = worker.join().unwrap();
    assert_eq!(response.status, 404, "{}", response.body);
    assert!(response.body.contains("<Code>NoSuchBucket</Code>"), "{}", response.body);
    assert!(
        !response.headers.contains_key("access-control-allow-origin"),
        "body={}, headers={:?}, late_lookups={}",
        response.body,
        response.headers,
        frontend.test_actual_cors_metadata_lookup_count()
    );
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_part_missing_upload_uses_target_snapshot_cors() {
    const BUCKET: &str = "contract-bucket";
    let tmp = test_util::tempdir();
    let frontend = setup_frontend(tmp.path());
    let upload_id = create_test_bucket_and_upload(&frontend, BUCKET, "key");
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: bucket_request(BUCKET),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
    }).unwrap();
    frontend.coordinator.abort_multipart_upload(&crate::coordinator::MultipartObjectRequest::new(
        storage::BucketName::try_from(BUCKET.to_owned()).unwrap(),
        storage::ObjectKey::try_from("key".to_owned()).unwrap(),
        storage::UploadId::try_from(upload_id.clone()).unwrap(),
        server_core::coordinator::test_helpers::requester(TEST_ACCESS_KEY),
        None,
    )).unwrap();
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let path = format!("/{BUCKET}/key?partNumber=1&uploadId={upload_id}");
    let body = b"payload";
    let signed = sign_headers("PUT", &path, &addr, body, &[("origin", "https://example.com")]);
    let request = format!(
        "PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nOrigin: https://example.com\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        signed.authorization, signed.amz_date, signed.amz_content_sha256, body.len()
    );
    let response = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, body));
    assert_eq!(response.status, 404, "{}", response.body);
    assert!(response.body.contains("<Code>NoSuchUpload</Code>"), "{}", response.body);
    assert_eq!(response.headers.get("access-control-allow-origin").map(String::as_str), Some("https://example.com"));
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_part_invalid_id_uses_bucket_snapshot_cors() {
    const BUCKET: &str = "contract-bucket";
    let tmp = test_util::tempdir();
    let frontend = setup_frontend(tmp.path());
    create_test_bucket(&frontend, BUCKET);
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: bucket_request(BUCKET),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
    }).unwrap();
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let path = format!("/{BUCKET}/key?partNumber=1&uploadId=missing-upload");
    let body = b"payload";
    let signed = sign_headers("PUT", &path, &addr, body, &[("origin", "https://example.com")]);
    let request = format!(
        "PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nOrigin: https://example.com\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        signed.authorization, signed.amz_date, signed.amz_content_sha256, body.len()
    );
    let response = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, body));
    assert_eq!(response.status, 404, "{}", response.body);
    assert_eq!(response.headers.get("access-control-allow-origin").map(String::as_str), Some("https://example.com"));
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_part_missing_or_empty_id_uses_pre_acquisition_cors() {
    const BUCKET: &str = "contract-bucket";
    let tmp = test_util::tempdir();
    let frontend = setup_frontend(tmp.path());
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let body = b"payload";
    for bucket_exists in [false, true] {
        if bucket_exists {
            create_test_bucket(&frontend, BUCKET);
            frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
                bucket: bucket_request(BUCKET),
                config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
            }).unwrap();
        }
        for query in ["partNumber=1", "partNumber=1&uploadId="] {
            let path = format!("/{BUCKET}/key?{query}");
            for origin in [None, Some("https://example.com")] {
                let extra = origin.map_or_else(Vec::new, |value| vec![("origin", value)]);
                let signed = sign_headers("PUT", &path, &addr, body, &extra);
                let origin_header = origin.map_or(String::new(), |value| format!("Origin: {value}\r\n"));
                let request = format!(
                    "PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\n{origin_header}Content-Length: {}\r\nConnection: close\r\n\r\n",
                    signed.authorization, signed.amz_date, signed.amz_content_sha256, body.len()
                );
                let response = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, body));
                assert_eq!(response.status, 400, "bucket_exists={bucket_exists} query={query} origin={origin:?}: {}", response.body);
                assert!(response.body.contains("<Code>InvalidArgument</Code>"), "bucket_exists={bucket_exists} query={query} origin={origin:?}: {}", response.body);
                assert_eq!(
                    response.headers.get("access-control-allow-origin").map(String::as_str),
                    if bucket_exists { origin } else { None },
                    "bucket_exists={bucket_exists} query={query} origin={origin:?}"
                );
            }
        }
    }
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_part_bucket_precedes_upload_id_validation_with_or_without_origin() {
    const BUCKET: &str = "contract-bucket";
    let tmp = test_util::tempdir();
    let frontend = setup_frontend(tmp.path());
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let body = b"payload";
    for bucket_exists in [false, true] {
        if bucket_exists {
            create_test_bucket(&frontend, BUCKET);
            frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
                bucket: bucket_request(BUCKET),
                config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
            }).unwrap();
        }
        for length in [14, 128, 1025] {
            let upload_id = "a".repeat(length);
            let path = format!("/{BUCKET}/key?partNumber=1&uploadId={upload_id}");
            for origin in [None, Some("https://example.com")] {
                let extra = origin.map_or_else(Vec::new, |value| vec![("origin", value)]);
                let signed = sign_headers("PUT", &path, &addr, body, &extra);
                let origin_header = origin.map_or(String::new(), |value| format!("Origin: {value}\r\n"));
                let request = format!(
                    "PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\n{origin_header}Content-Length: {}\r\nConnection: close\r\n\r\n",
                    signed.authorization, signed.amz_date, signed.amz_content_sha256, body.len()
                );
                let response = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, body));
                let code = if bucket_exists { "NoSuchUpload" } else { "NoSuchBucket" };
                assert_eq!(response.status, 404, "bucket_exists={bucket_exists} length={length} origin={origin:?}: {}", response.body);
                assert!(response.body.contains(&format!("<Code>{code}</Code>")), "bucket_exists={bucket_exists} length={length} origin={origin:?}: {}", response.body);
                assert_eq!(
                    response.headers.get("access-control-allow-origin").map(String::as_str),
                    if bucket_exists { origin } else { None },
                    "bucket_exists={bucket_exists} length={length} origin={origin:?}"
                );
            }
        }
    }
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn post_object_wrong_content_type_uses_pre_acquisition_cors_lookup() {
    const BUCKET: &str = "contract-bucket";
    let tmp = test_util::tempdir();
    let frontend = setup_frontend(tmp.path());
    create_test_bucket(&frontend, BUCKET);
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: bucket_request(BUCKET),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>POST</AllowedMethod></CORSRule></CORSConfiguration>",
    }).unwrap();
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let request = format!(
        "POST /{BUCKET} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: text/plain\r\nOrigin: https://example.com\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    let response = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, b""));
    assert_eq!(response.status, 412, "{}", response.body);
    assert_eq!(response.headers.get("access-control-allow-origin").map(String::as_str), Some("https://example.com"));
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_part_wrong_region_missing_account_bucket_omits_region_hint() {
    const BUCKET: &str = "contract-bucket-111122223333-us-west-2-an";
    let tmp = test_util::tempdir();
    let cluster = open_dynamic_test_storage_cluster(tmp.path());
    let frontend = setup_frontend_with_storage_handle_in_region(
        test_storage_route_handle(cluster),
        "us-west-2",
    );
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let path = format!("/{BUCKET}/key?partNumber=1&uploadId=missing-upload");
    for origin in [None, Some("https://example.com")] {
        let extra = origin.map_or_else(Vec::new, |value| vec![("origin", value)]);
        let signed = sign_headers("PUT", &path, &addr, b"payload", &extra);
        let origin_header = origin.map_or(String::new(), |value| format!("Origin: {value}\r\n"));
        let request = format!(
            "PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\n{origin_header}Content-Length: 7\r\nConnection: close\r\n\r\n",
            signed.authorization, signed.amz_date, signed.amz_content_sha256
        );
        let response = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, b"payload"));
        assert_eq!(response.status, 400, "origin={origin:?}: {}", response.body);
        assert!(response.body.contains("<Code>AuthorizationHeaderMalformed</Code>"), "{}", response.body);
        assert!(!response.headers.contains_key("x-amz-bucket-region"), "origin={origin:?}");
    }
}
