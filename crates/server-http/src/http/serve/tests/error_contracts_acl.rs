// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_acl_rejections_preserve_original_and_redact_grantees() {
    const HOST: &str = "contract-put-acl";
    const PATH: &str = "/contract-bucket/key";
    const READ: &str = "x-amz-grant-read";
    const FORMAT: &str = "Argument format not recognized";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_test_bucket(&frontend, "contract-bucket");
    let (tx, rx) = std::sync::mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(HOST, move |obs| {
        let source = obs.source.upgrade().unwrap();
        tx.send((obs, source)).unwrap();
    });
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let bad = (READ, "private-invalid");
    let canned = ("x-amz-acl", "private-invalid");
    let encryption = ("x-amz-server-side-encryption", "invalid");
    let owner = s3_types::CanonicalUserId::from_principal(TEST_ACCESS_KEY);
    let known = format!(r#"id="{}""#, owner.as_str());
    let unknown = "f".repeat(64);
    let unknown_grant = format!("id={unknown}");
    let argument = |key: &str, value: &str| {
        format!("<ArgumentName>{key}</ArgumentName><ArgumentValue>{value}</ArgumentValue>")
    };
    let short_id = "0123456789abcdef0123456789abcdef";
    let short_grant = format!("id={short_id}");
    let nbsp = format!("id=\u{a0}{}", owner.as_str());
    let after_quote = format!("{known}\u{a0}");
    let before_equals = format!("id\u{a0}={}", owner.as_str());
    let after_comma = format!("{known},\u{a0}{known}");
    let hundred = vec![known.as_str(); 100].join(",");
    let over = format!("{hundred},{known}");
    let malformed = format!("{known},bad");
    const LIMIT: &str = "Exceeded number of grantees per ACL";
    let cases = [
        (
            vec![(READ, over.as_str())],
            "TooManyGrants",
            "InvalidArgument",
            LIMIT,
            argument(READ, &over),
        ),
        (
            vec![(READ, &hundred), (READ, &known)],
            "TooManyGrants",
            "InvalidArgument",
            LIMIT,
            argument(READ, &known),
        ),
        (
            vec![("x-amz-grant-write", &known), (READ, &hundred)],
            "TooManyGrants",
            "InvalidArgument",
            LIMIT,
            argument("x-amz-grant-write", &known),
        ),
        (
            vec![(READ, &hundred), (READ, &malformed)],
            "Format",
            "InvalidArgument",
            FORMAT,
            argument(READ, &malformed),
        ),
        (
            vec![(READ, &short_grant)],
            "InvalidId",
            "InvalidArgument",
            "Invalid id",
            argument("id", short_id),
        ),
        (
            vec![(READ, &nbsp)],
            "InvalidId",
            "InvalidArgument",
            "Invalid id",
            argument("id", &format!("Â\u{a0}{}", owner.as_str())),
        ),
        (
            vec![(READ, &after_quote)],
            "Format",
            "InvalidArgument",
            FORMAT,
            argument(READ, &format!("{known}Â\u{a0}")),
        ),
        (
            vec![(READ, &before_equals)],
            "Format",
            "InvalidArgument",
            FORMAT,
            argument(READ, &format!("idÂ\u{a0}={}", owner.as_str())),
        ),
        (
            vec![(READ, &after_comma)],
            "Format",
            "InvalidArgument",
            FORMAT,
            argument(READ, &format!("{known},Â\u{a0}{known}")),
        ),
        (
            vec![(READ, "id=é")],
            "InvalidId",
            "InvalidArgument",
            "Invalid id",
            argument("id", "Ã©"),
        ),
        (
            vec![(READ, "uri=é")],
            "InvalidUri",
            "InvalidArgument",
            "Invalid group uri",
            argument("uri", "Ã©"),
        ),
        (
            vec![("x-amz-acl", "é")],
            "InvalidCanned",
            "InvalidArgument",
            "",
            argument("x-amz-acl", "Ã©"),
        ),
        (
            vec![canned, encryption],
            "InvalidCanned",
            "InvalidArgument",
            "",
            argument("x-amz-acl", "private-invalid"),
        ),
        (
            vec![canned, bad, encryption],
            "Mixed",
            "InvalidRequest",
            "Specifying both Canned ACLs and Header Grants is not allowed",
            String::new(),
        ),
        (
            vec![(READ, &known), (READ, "other=\"private&<\"")],
            "Format",
            "InvalidArgument",
            FORMAT,
            argument(READ, "other=\"private&amp;&lt;\""),
        ),
        (
            vec![("x-amz-grant-write", "uri=bad"), bad],
            "Format",
            "InvalidArgument",
            FORMAT,
            argument(READ, "private-invalid"),
        ),
        (
            vec![
                ("x-amz-grant-read-acp", "bad"),
                ("x-amz-grant-full-control", "id=x"),
            ],
            "Format",
            "InvalidArgument",
            FORMAT,
            argument("x-amz-grant-full-control", "id=x"),
        ),
        (
            vec![(READ, ""), ("x-amz-grant-write", "bad")],
            "Format",
            "InvalidArgument",
            FORMAT,
            argument(READ, ""),
        ),
        (
            vec![(READ, "id=\"private")],
            "Format",
            "InvalidArgument",
            FORMAT,
            argument(READ, "id=\"private"),
        ),
        (
            vec![(READ, &unknown_grant)],
            "InvalidId",
            "InvalidArgument",
            "Invalid id",
            argument("id", &unknown),
        ),
        (
            vec![(READ, r#"ID=" private,\"value ", bad"#), encryption],
            "InvalidId",
            "InvalidArgument",
            "Invalid id",
            argument("id", " private,\"value "),
        ),
        (
            vec![("x-amz-grant-write-acp", "URI=private")],
            "InvalidUri",
            "InvalidArgument",
            "Invalid group uri",
            argument("uri", "private"),
        ),
        (
            vec![(READ, "emailAddress=private@example.invalid"), encryption],
            "Email",
            "MethodNotAllowed",
            "The specified method is not allowed against this resource.",
            "<Method>PUT</Method><ResourceType>ACL</ResourceType>".into(),
        ),
    ];
    for streaming in [false, true] {
        let accepted = contract_put_with_body(
            &frontend,
            &addr,
            streaming,
            PATH,
            &[(READ, &hundred)],
            b"original",
        )
        .await;
        assert_eq!(accepted.status, 200, "{}", accepted.body);
        for (headers, identity, code, message, detail) in &cases {
            let response =
                contract_validation_put(&frontend, &addr, streaming, PATH, headers).await;
            assert_eq!(
                response.status,
                if *identity == "Email" { 405 } else { 400 },
                "{identity}: {}",
                response.body
            );
            let id = response.assert_xml_headers(HOST, None);
            assert_eq!(response.body, format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code><Message>{message}</Message>{detail}<RequestId>{id}</RequestId><HostId>{HOST}</HostId></Error>"
            ));
            let (obs, source) = rx.try_recv().unwrap();
            assert_eq!(obs.stage, "Validation");
            assert_eq!(obs.identity, format!("PutAcl({identity})"));
            assert_eq!(&obs.source_code, code);
            assert!(obs
                .profile
                .contains(if streaming { "Streaming" } else { "Buffered" }));
            let diagnostic = format!("{source:?}");
            for value in ["private", owner.as_str(), &unknown, short_id, "Ã©"] {
                assert!(!diagnostic.contains(value));
            }
        }
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                .unwrap(),
            0
        );
        let get = contract_signed_get(&addr, &[]);
        let read = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &get, b""));
        assert_eq!(read.status, 200);
        assert_eq!(read.body, "original");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_acl_ownership_checks_count_repeated_grants() {
    const PATH: &str = "/contract-bucket/key";
    let tmp = test_util::tempdir();
    let frontend = setup_frontend(tmp.path());
    frontend
        .coordinator
        .create_bucket(&crate::coordinator::CreateBucketRequest {
            name: storage::BucketName::try_from("contract-bucket".to_owned()).unwrap(),
            requester: server_core::coordinator::test_helpers::requester(TEST_ACCESS_KEY),
            namespace: s3_types::BucketNamespace::Global,
            acl: crate::coordinator::CreateBucketAcl::DefaultPrivate,
            ownership: crate::coordinator::BucketObjectOwnership::BucketOwnerEnforced,
            object_lock_enabled: false,
        })
        .unwrap();
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let owner = s3_types::CanonicalUserId::from_principal(TEST_ACCESS_KEY);
    let value = format!("id={}", owner.as_str());
    let grant = ("x-amz-grant-full-control", value.as_str());
    for streaming in [false, true] {
        for fields in [
            vec![grant],
            vec![("x-amz-acl", "private"), ("x-amz-grant-read", "")],
            vec![("x-amz-acl", ""), ("x-amz-acl", "bad")],
        ] {
            let response =
                contract_put_with_body(&frontend, &addr, streaming, PATH, &fields, b"original")
                    .await;
            assert_eq!(response.status, 200, "{}", response.body);
        }
        for fields in [
            vec![grant, grant],
            vec![("x-amz-grant-read", "id=65a011a29cdf8ec533ec3d1ccaae921c")],
            vec![("x-amz-acl", "log-delivery-write")],
        ] {
            let response =
                contract_validation_put(&frontend, &addr, streaming, PATH, &fields).await;
            assert_eq!(response.status, 400, "{}", response.body);
            let id = response.assert_xml_headers("host-id", None);
            assert_eq!(response.body,format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>AccessControlListNotSupported</Code><Message>The bucket does not allow ACLs</Message><RequestId>{id}</RequestId><HostId>host-id</HostId></Error>"));
        }
        let get = contract_signed_get(&addr, &[]);
        let read = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &get, b""));
        assert_eq!(read.status, 200);
        assert_eq!(read.body, "original");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_acl_anonymous_grants_obey_public_access_controls() {
    const PATH: &str = "/contract-bucket/key";
    const ID: &str = "id=65a011a29cdf8ec533ec3d1ccaae921c";
    let tmp = test_util::tempdir();
    let frontend = setup_frontend(tmp.path());
    create_test_bucket(&frontend, "contract-bucket");
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let controls = |block_public_acls, ignore_public_acls| {
        frontend
            .coordinator
            .put_bucket_public_access_block(
                &crate::coordinator::PutBucketPublicAccessBlockRequest {
                    bucket: bucket_request("contract-bucket"),
                    config: storage::PublicAccessBlockConfig {
                        block_public_acls,
                        ignore_public_acls,
                        ..Default::default()
                    },
                },
            )
            .unwrap();
    };
    let get = || {
        let raw = format!("GET {PATH} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
        ContractWireResponse::from_wire(&send_raw_http_request(&addr, &raw, b""))
    };
    for streaming in [false, true] {
        controls(false, false);
        let accepted = contract_put_with_body(
            &frontend,
            &addr,
            streaming,
            PATH,
            &[("x-amz-grant-read", ID)],
            b"original",
        )
        .await;
        assert_eq!(accepted.status, 200, "{}", accepted.body);
        let anonymous = get();
        assert_eq!(anonymous.status, 200, "{}", anonymous.body);
        assert_eq!(anonymous.body, "original");
        controls(true, false);
        for header in [
            "x-amz-grant-read",
            "x-amz-grant-write",
            "x-amz-grant-read-acp",
            "x-amz-grant-write-acp",
            "x-amz-grant-full-control",
        ] {
            let denied =
                contract_validation_put(&frontend, &addr, streaming, PATH, &[(header, ID)]).await;
            assert_eq!(denied.status, 403, "{header}: {}", denied.body);
            assert!(denied.body.contains("<Code>AccessDenied</Code>"));
        }
        assert_eq!(get().body, "original");
        controls(false, true);
        assert_eq!(get().status, 403);
    }
}
