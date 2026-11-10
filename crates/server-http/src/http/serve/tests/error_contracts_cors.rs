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
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 1);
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
    let ids = WireResponseIds::new("zero-budget-request", "zero-budget-host");
    let response = frontend.handle_s3_request(&request, &ids);
    assert_eq!(response.status_code, 200);
    let response = crate::http::contracts::prime(response, 0, &ids);
    assert_eq!(response.status_code, 500);
    assert!(
        response.stream.is_none(),
        "opaque error is fully serialized"
    );
    assert!(!response
        .headers
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("etag")));
    let observation = response.mapped_failure.as_ref().unwrap().test_observation();
    assert_eq!(observation.profile, "Get { conditional: false }");
    assert_eq!(observation.stage, "OutgoingPreflight");
    assert_eq!(observation.identity, "Xml(Internal)");
    assert_eq!(observation.channel, "OrdinaryXml");
}
