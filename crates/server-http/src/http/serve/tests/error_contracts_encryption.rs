// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

// Keep TLS on the intake when exercising the streaming preparation path.
// All cases here must fail before a body can be accepted.
async fn rejected_encrypted_put(
    frontend: &HttpFrontend,
    streaming: bool,
    headers: &[(&str, &str)],
) -> ContractWireResponse {
    let mut headers = headers.to_vec();
    headers.push(("content-length", "4"));
    let req = contract_buffered_put_headers("/contract-bucket/key", b"data", &headers);
    let response = if streaming {
        let crate::http::router::StreamingRoute::PutObject(selected) =
            frontend.streaming_route_for_test(req).unwrap()
        else {
            panic!("expected ordinary PUT");
        };
        match crate::http::StreamingPutRequest::new(selected)
            .prepare(frontend, false)
            .into_result()
        {
            Err(failure) => failure.render(),
            Ok(_) => panic!("unexpected streaming body admission"),
        }
    } else {
        frontend.handle_s3_request(req)
    };
    contract_collect_buffered_put(response).await
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_encryption_put_header_rejections_are_distinct_and_keep_key_material_out_of_diagnostics(
) {
    const HOST: &str = "contract-encryption-headers";
    const KEY: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
    const DIGEST: &str = "cLyPS3KoaSFGi/joRB3OUQ==";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_test_bucket(&frontend, "contract-bucket");
    let (tx, rx) = std::sync::mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(HOST, move |observation| {
        let source = observation.source.upgrade().unwrap();
        let diagnostic = format!("{source:?}");
        for secret in [
            KEY,
            DIGEST,
            "cLyPS3KoaSFGi/joRB3OUR==",
            "second-key",
            "second-digest",
            "!!!!",
            "!!!AAA",
            "AA=",
        ] {
            assert!(!diagnostic.contains(secret));
        }
        tx.send(observation).unwrap();
    });
    let method = ("x-amz-server-side-encryption", "AES256");
    let alg = ("x-amz-server-side-encryption-customer-algorithm", "AES256");
    let key = ("x-amz-server-side-encryption-customer-key", KEY);
    let digest = ("x-amz-server-side-encryption-customer-key-md5", DIGEST);
    let kms = ("x-amz-server-side-encryption-aws-kms-key-id", "example-id");
    let duplicate = "The Encryption request you specified is not valid. Only one encryption algorithm should be specified.";
    let mismatch = "The calculated MD5 hash of the key did not match the hash that was provided.";
    // Changing Q to R sets one unused bit in the MD5's final symbol.
    // The digest decoder must still require canonical Base64.
    let noncanonical_digest = (digest.0, "cLyPS3KoaSFGi/joRB3OUR==");
    let mut cases = vec![
        (vec![alg, key, noncanonical_digest], "DigestMismatch", "InvalidArgument",
         mismatch, method.0, ""),
        (vec![alg, key, (digest.0, "!")], "DigestMismatch", "InvalidArgument",
         mismatch, method.0, ""),
        (vec![alg, (key.0, "!!!AAAA"), digest], "DigestMismatch", "InvalidArgument",
         mismatch, method.0, ""),
        (vec![alg, (key.0, "!!!AAA"), digest], "KeyTooShort", "InvalidArgument",
         "The secret key was invalid - too short.", method.0, "<ArgumentValue>!!!AAA</ArgumentValue>"),
        (vec![alg, (key.0, "!!!!"), digest], "KeyTooShort", "InvalidArgument",
         "The secret key was invalid - too short.", method.0, "<ArgumentValue>!!!!</ArgumentValue>"),
        (vec![alg, (key.0, "AA="), digest], "InvalidKeyEncoding", "InvalidArgument",
         "The secret key was improperly encoded. The secret key must be Base64 encoded.",
         method.0, "<ArgumentValue>AA=</ArgumentValue>"),
        (vec![alg, method], "Incompatible", "InvalidArgument",
         "Server Side Encryption with Customer provided key is incompatible with the encryption method specified",
         method.0, "<ArgumentValue>AES256</ArgumentValue>"),
    ];
    for other in [
        ("if-match", "*"),
        ("content-md5", "bad"),
        ("x-amz-checksum-crc32", "bad"),
    ] {
        cases.push((
            vec![method, (method.0, "bad\"&<>"), other],
            "DuplicateAlgorithm",
            "InvalidEncryptionAlgorithmError",
            duplicate,
            method.0,
            "<ArgumentValue>bad\"&amp;&lt;&gt;</ArgumentValue>",
        ));
    }
    for other in [None, Some(method), Some(kms)] {
        let mut headers = vec![alg, key, digest];
        headers.extend(other);
        for (extra, identity, code, message, name, value) in [
            (
                (alg.0, "bogus"),
                "DuplicateAlgorithm",
                "InvalidEncryptionAlgorithmError",
                duplicate,
                alg.0,
                "<ArgumentValue>bogus</ArgumentValue>",
            ),
            (
                (key.0, "second-key"),
                "DuplicateKey",
                "InvalidArgument",
                "Only one secret key should be specified",
                key.0,
                "<ArgumentValue>second-key</ArgumentValue>",
            ),
            (
                (digest.0, "second-digest"),
                "DuplicateDigest",
                "InvalidArgument",
                "Only one key hash should be specified",
                "x-amz-server-side-encryption-customer-key-MD5",
                "<ArgumentValue>second-digest</ArgumentValue>",
            ),
        ] {
            let mut duplicated = headers.clone();
            duplicated.push(extra);
            cases.push((duplicated, identity, code, message, name, value));
        }
    }
    for streaming in [false, true] {
        for (headers, identity, code, message, name, value) in &cases {
            let response = rejected_encrypted_put(&frontend, streaming, headers).await;
            assert_eq!(response.status, 400, "{}", response.body);
            let id = response.assert_xml_headers(HOST, None);
            assert_eq!(response.body, format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code><Message>{message}</Message>\
                 <ArgumentName>{name}</ArgumentName>{value}<RequestId>{id}</RequestId><HostId>{HOST}</HostId></Error>"
            ));
            let obs = rx.try_recv().unwrap();
            assert_eq!(obs.identity, format!("PutEncryption(Header({identity}))"));
            assert_eq!(obs.stage, "Validation");
            assert_eq!(obs.source_code, *code);
        }
    }
    let (addr, _server) = start_test_server(frontend).await;
    assert_signed_head_not_found(&addr, "contract-bucket", "key");
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_encryption_missing_write_providers_fail_at_preparation_in_both_modes() {
    const HOST: &str = "contract-encryption-provider";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    let fe = Arc::get_mut(&mut frontend).unwrap();
    fe.host_id = Arc::from(HOST);
    fe.coordinator = Arc::new(
        server_core::coordinator::Coordinator::new_with_storage_cluster(
            Arc::clone(&fe.test_storage_cluster),
            "us-east-1".into(),
            None,
        )
        .unwrap(),
    );
    create_test_bucket(&frontend, "contract-bucket");
    let (tx, rx) = std::sync::mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(HOST, move |obs| {
        tx.send(obs).unwrap();
    });
    let customer = [
        ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
        (
            "x-amz-server-side-encryption-customer-key",
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        ),
        (
            "x-amz-server-side-encryption-customer-key-md5",
            "cLyPS3KoaSFGi/joRB3OUQ==",
        ),
    ];
    for streaming in [false, true] {
        for (headers, provider, message) in [
            (
                &[][..],
                "Managed",
                "SSE-S3 requires managed key provider configuration",
            ),
            (
                &customer[..],
                "CustomerValidator",
                "SSE-C requires ARGMIN_SSE_C_VALIDATOR_KEY",
            ),
        ] {
            let response = rejected_encrypted_put(&frontend, streaming, headers).await;
            assert_eq!(response.status, 501, "{}", response.body);
            let id = response.assert_xml_headers(HOST, None);
            assert_eq!(response.body,format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>NotImplemented</Code>\
                 <Message>{message}</Message><Resource>/contract-bucket/key</Resource><RequestId>{id}</RequestId></Error>"
            ));
            let obs = rx.try_recv().unwrap();
            assert_eq!(obs.identity, format!("PutEncryption(Provider({provider}))"));
            assert_eq!(obs.stage, "Execution");
        }
    }
    assert_eq!(
        storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster).unwrap(),
        0
    );
    let (addr, _server) = start_test_server(frontend).await;
    assert_signed_head_not_found(&addr, "contract-bucket", "key");
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_encryption_get_pins_competing_errors_and_rejects_extra_customer_keys() {
    const HOST: &str = "contract-encryption-get";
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
    let managed = ("x-amz-server-side-encryption", "AES256");
    let alg = ("x-amz-server-side-encryption-customer-algorithm", "AES256");
    let key = (
        "x-amz-server-side-encryption-customer-key",
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
    );
    let digest = (
        "x-amz-server-side-encryption-customer-key-md5",
        "cLyPS3KoaSFGi/joRB3OUQ==",
    );
    for (extras, stage, identity, fields) in [
        (vec![managed,alg],"Validation","GetEncryptionHeader",
        "<Code>InvalidArgument</Code><Message>x-amz-server-side-encryption header is not supported for this operation.</Message><ArgumentName>x-amz-server-side-encryption</ArgumentName><ArgumentValue>AES256</ArgumentValue>"),
        (vec![(alg.0,"bogus"),key,(digest.0,"!")],"Validation","GetCustomerHeader(DigestMismatch)",
        "<Code>InvalidArgument</Code><Message>The calculated MD5 hash of the key did not match the hash that was provided.</Message><ArgumentName>x-amz-server-side-encryption</ArgumentName>"),
        (vec![alg,key,(digest.0,"!!!cLyPS3KoaSFGi/joRB3OUQ==")],"Validation","GetCustomerHeader(DigestMismatch)",
        "<Code>InvalidArgument</Code><Message>The calculated MD5 hash of the key did not match the hash that was provided.</Message><ArgumentName>x-amz-server-side-encryption</ArgumentName>"),
        (vec![alg,(key.0,"!!!AAA"),digest],"Validation","GetCustomerHeader(KeyTooShort)",
        "<Code>InvalidArgument</Code><Message>The secret key was invalid - too short.</Message><ArgumentName>x-amz-server-side-encryption</ArgumentName><ArgumentValue>!!!AAA</ArgumentValue>"),
        (vec![alg,(key.0,"!!!AAAA"),digest],"Validation","GetCustomerHeader(DigestMismatch)",
        "<Code>InvalidArgument</Code><Message>The calculated MD5 hash of the key did not match the hash that was provided.</Message><ArgumentName>x-amz-server-side-encryption</ArgumentName>"),
        (vec![alg,key,digest],"Execution","GetEncryption(UnexpectedKey)",
        "<Code>InvalidRequest</Code><Message>The encryption parameters are not applicable to this object.</Message>"),
    ] {
        let signed = sign_headers("GET",PATH,"localhost",b"",&extras);
        let mut headers = vec![
            ("host","localhost"),
            ("authorization",&signed.authorization),
            ("x-amz-date",&signed.amz_date),
            ("x-amz-content-sha256",&signed.amz_content_sha256),
        ];
        headers.extend_from_slice(&extras);
        let req = make_s3req("GET",PATH,&headers);
        let response = contract_collect_buffered_put(frontend.handle_s3_request(req)).await;
        assert_eq!(response.status,400,"{}",response.body);
        let id=response.assert_xml_headers(HOST,None);
        assert_eq!(response.body,format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error>{fields}<RequestId>{id}</RequestId><HostId>{HOST}</HostId></Error>"
        ));
        let observation = rx.try_recv().unwrap();
        assert_eq!(observation.stage,stage);
        assert_eq!(observation.identity,identity);
    }
}
