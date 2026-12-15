// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_checksum_declarations_and_mismatches_have_distinct_owners() {
    const HOST: &str = "contract-put-checksum";
    const PATH: &str = "/contract-bucket/key";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_test_bucket(&frontend, "contract-bucket");
    put_test_object(&frontend, "contract-bucket", "key", b"original");
    let (tx, rx) = std::sync::mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(HOST, move |obs| {
        tx.send(obs).unwrap();
    });
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let md5 = ("content-md5", "EjRWeJCrze8SNFZ4kKvN7w==");
    let bad_crc = ("x-amz-checksum-crc32", "AAAAAA==");
    let invalid = ("x-amz-checksum-crc32", "bad");
    let trailer = ("x-amz-trailer", "x-amz-checksum-crc32");
    let sdk = ("x-amz-sdk-checksum-algorithm", "SHA256");
    let sha = ("x-amz-checksum-sha256", "bad");
    let second = ("x-amz-checksum-sha256", "bad2");
    let cases = [
        (
            vec![sdk, sdk, ("content-md5", "bad")],
            "Validation",
            "InvalidContentMd5",
            "InvalidDigest",
            "The Content-MD5 you specified was invalid.",
            "<Content-MD5>bad</Content-MD5>",
        ),
        (
            vec![trailer, trailer, ("content-md5", "bad")],
            "Validation",
            r#"Duplicate("x-amz-trailer")"#,
            "InvalidArgument",
            "Only one value may be specified.",
            "<ArgumentName>x-amz-trailer</ArgumentName><ArgumentValue>x-amz-checksum-crc32</ArgumentValue>",
        ),
        (
            vec![bad_crc, sha, second],
            "Validation",
            r#"Duplicate("x-amz-checksum-sha256")"#,
            "InvalidArgument",
            "Only one value may be specified.",
            "<ArgumentName>x-amz-checksum-sha256</ArgumentName><ArgumentValue>bad2</ArgumentValue>",
        ),
        (
            vec![invalid, ("content-md5", "bad")],
            "Validation",
            "InvalidContentMd5",
            "InvalidDigest",
            "The Content-MD5 you specified was invalid.",
            "<Content-MD5>bad</Content-MD5>",
        ),
        (
            vec![invalid, md5],
            "Validation",
            "InvalidInline(Crc32)",
            "InvalidRequest",
            "Value for x-amz-checksum-crc32 header is invalid.",
            "",
        ),
        (
            vec![bad_crc, trailer],
            "Validation",
            "InlineAndTrailer",
            "InvalidRequest",
            "Expecting a single x-amz-checksum- header",
            "",
        ),
        (
            vec![bad_crc, ("x-amz-sdk-checksum-algorithm", "SHA256")],
            "Validation",
            "InvalidSdkAlgorithm",
            "InvalidRequest",
            "Value for x-amz-sdk-checksum-algorithm header is invalid.",
            "",
        ),
        (
            vec![trailer, md5],
            "RequestBody",
            "MalformedTrailer",
            "MalformedTrailerError",
            "The request contained trailing data that was not well-formed or did not conform to our published schema.",
            "",
        ),
        (
            vec![md5, bad_crc],
            "RequestBody",
            "ContentMd5Mismatch",
            "BadDigest",
            "The Content-MD5 you specified did not match what we received.",
            "<CalculatedDigest>VuKH70spfLFC/HEMy9kMCw==</CalculatedDigest><ExpectedDigest>1234567890abcdef1234567890abcdef</ExpectedDigest>",
        ),
        (
            vec![bad_crc],
            "RequestBody",
            "DigestMismatch(Crc32)",
            "BadDigest",
            "The CRC32 you specified did not match the calculated checksum.",
            "",
        ),
    ];
    for streaming in [false, true] {
        for (headers, stage, kind, code, message, fields) in &cases {
            let response =
                contract_validation_put(&frontend, &addr, streaming, PATH, headers).await;
            assert_eq!(response.status, 400, "{}", response.body);
            let id = response.assert_xml_headers(HOST, None);
            assert_eq!(response.body, format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code><Message>{message}</Message>{fields}<RequestId>{id}</RequestId><HostId>{HOST}</HostId></Error>"
            ));
            let obs = rx.try_recv().unwrap();
            assert_eq!(obs.identity, format!("PutChecksum({kind})"));
            assert_eq!(obs.stage, *stage);
            assert_eq!(obs.source_code, *code);
            assert!(obs
                .profile
                .contains(if streaming { "Streaming" } else { "Buffered" }));
        }
        let read = send_raw_http_request(&addr, &contract_signed_get(&addr, &[]), b"");
        assert_eq!(ContractWireResponse::from_wire(&read).body, "original");
    }
}

async fn send_contract_unsigned_trailer_put(
    frontend: &HttpFrontend,
    addr: &str,
    payload: &[u8],
    trailer: &str,
) -> ContractWireResponse {
    const PATH: &str = "/contract-bucket/key";
    let signed = sign_streaming_headers_with_token(
        "PUT",
        PATH,
        addr,
        payload.len(),
        &[("x-amz-trailer", "x-amz-checksum-crc32")],
        "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
    );
    let mut wire = format!("{:x}\r\n", payload.len()).into_bytes();
    wire.extend_from_slice(payload);
    wire.extend_from_slice(b"\r\n0\r\n");
    let end = format!("{trailer}\r\n");
    let request = format!(
        "PUT {PATH} HTTP/1.1\r\n\
             Host: {addr}\r\n\
             Authorization: {}\r\n\
             x-amz-date: {}\r\n\
             x-amz-content-sha256: {}\r\n\
             content-encoding: aws-chunked\r\n\
             x-amz-decoded-content-length: {}\r\n\
             x-amz-trailer: x-amz-checksum-crc32\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\r\n",
        signed.authorization,
        signed.amz_date,
        signed.amz_content_sha256,
        payload.len(),
        wire.len() + end.len()
    );
    let mut stream = StdTcpStream::connect(addr).unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    stream.write_all(&wire).unwrap();
    if payload.len() > storage::INTERNAL_SEGMENT_SIZE {
        // Withhold the trailers until the durable session actually exists.
        tokio::time::timeout(Duration::from_secs(10), async {
            while storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                .unwrap()
                == 0
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("PUT did not promote before verification");
    }
    stream.write_all(end.as_bytes()).unwrap();
    ContractWireResponse::from_wire(&read_http_response(&mut stream, Duration::from_secs(5)))
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_missing_or_invalid_trailer_aborts_promoted_session() {
    const HOST: &str = "contract-trailer-cleanup";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_test_bucket(&frontend, "contract-bucket");
    let (tx, rx) = std::sync::mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(HOST, move |obs| {
        tx.send(obs).unwrap();
    });
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let payload = vec![b'p'; storage::INTERNAL_SEGMENT_SIZE + 17];
    for (trailer, identity, code) in [
        ("", "MalformedTrailer", "MalformedTrailerError"),
        (
            "x-amz-checksum-crc32:bad\r\n",
            "InvalidTrailer(Crc32)",
            "InvalidRequest",
        ),
        (
            "x-amz-checksum-crc32:AAAAAA==\r\n",
            "DigestMismatch(Crc32)",
            "BadDigest",
        ),
    ] {
        let response =
            send_contract_unsigned_trailer_put(&frontend, &addr, &payload, trailer).await;
        assert_eq!(response.status, 400, "{}", response.body);
        response.assert_xml_headers(HOST, None);
        assert!(
            response.body.contains(&format!("<Code>{code}</Code>")),
            "{}",
            response.body
        );
        let obs = rx.try_recv().unwrap();
        assert_eq!(obs.identity, format!("PutChecksum({identity})"));
        assert_eq!(obs.stage, "RequestBody");
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                .unwrap(),
            0
        );
    }
    assert_signed_head_not_found(&addr, "contract-bucket", "key");
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_checksum_unsigned_signature_never_publishes_or_leaks_a_session() {
    use base64::Engine as _;
    let tmp = test_util::tempdir();
    let frontend = setup_frontend(tmp.path());
    create_test_bucket(&frontend, "contract-bucket");
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    for len in [5, storage::INTERNAL_SEGMENT_SIZE + 17] {
        let payload = vec![b'p'; len];
        let crc = base64::engine::general_purpose::STANDARD
            .encode(checksum::crc32::checksum(&payload).to_be_bytes());
        for signature in ["bad", &"0".repeat(64)] {
            let trailers =
                format!("x-amz-checksum-crc32:{crc}\r\nx-amz-trailer-signature:{signature}\r\n");
            let response =
                send_contract_unsigned_trailer_put(&frontend, &addr, &payload, &trailers).await;
            assert_eq!(response.status, 400, "{}", response.body);
            assert!(
                response.body.contains("<Code>MalformedTrailerError</Code>"),
                "{}",
                response.body
            );
            assert_eq!(
                storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                    .unwrap(),
                0
            );
            let get = send_raw_http_request(&addr, &contract_signed_get(&addr, &[]), b"");
            assert_eq!(ContractWireResponse::from_wire(&get).status, 404);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_checksum_payload_hash_mismatch_has_identical_xml_in_both_modes() {
    const HOST: &str = "contract-put-payload-hash";
    const PATH: &str = "/contract-bucket/key";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_test_bucket(&frontend, "contract-bucket");
    let (tx, rx) = std::sync::mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(HOST, move |obs| {
        tx.send(obs).unwrap();
    });
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let actual = b"world";
    let actual_hash = sha256_hex(actual);
    for streaming in [false, true] {
        let host = if streaming {
            addr.as_str()
        } else {
            "localhost"
        };
        let signed = sign_headers("PUT", PATH, host, b"hello", &[]);
        let claimed = &signed.amz_content_sha256;
        let response = if streaming {
            let request = format!(
                "PUT {PATH} HTTP/1.1\r\nHost: {host}\r\nAuthorization: {}\r\nx-amz-date: {}\r\n\
                 x-amz-content-sha256: {claimed}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                signed.authorization, signed.amz_date, actual.len()
            );
            ContractWireResponse::from_wire(&send_raw_http_request(host, &request, actual))
        } else {
            let parts = make_parts(
                "PUT",
                PATH,
                &[
                    ("host", host),
                    ("authorization", &signed.authorization),
                    ("x-amz-date", &signed.amz_date),
                    ("x-amz-content-sha256", claimed),
                ],
            );
            let req = S3Request::from_hyper(
                parts,
                bytes::Bytes::from_static(actual),
                TransportSecurity::Tls,
                0,
            )
            .unwrap();
            contract_collect_buffered_put(frontend.handle_s3_request(req)).await
        };
        assert_eq!(response.status, 400, "{}", response.body);
        let id = response.assert_xml_headers(HOST, None);
        assert_eq!(response.body, format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <Error><Code>XAmzContentSHA256Mismatch</Code>\
             <Message>The provided 'x-amz-content-sha256' header does not match what was computed.</Message>\
             <ClientComputedContentSHA256>{claimed}</ClientComputedContentSHA256>\
             <S3ComputedContentSHA256>{actual_hash}</S3ComputedContentSHA256>\
             <RequestId>{id}</RequestId><HostId>{HOST}</HostId></Error>"
        ));
        let obs = rx.try_recv().unwrap();
        assert_eq!(obs.identity, "PutChecksum(PayloadHashMismatch)");
        assert_eq!(
            obs.stage,
            if streaming {
                "RequestBody"
            } else {
                "Authentication"
            }
        );
    }
    assert_signed_head_not_found(&addr, "contract-bucket", "key");
}
