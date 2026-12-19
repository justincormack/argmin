// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_metadata_precedence_and_rejection_preserve_existing_data() {
    const HOST: &str = "contract-put-metadata";
    const PATH: &str = "/contract-bucket/key";
    const CLASS: &str = "x-amz-storage-class";
    const REDIRECT: &str = "x-amz-website-redirect-location";
    const INVALID_CLASS: &str = "The storage class you specified is not valid";
    const TOO_LARGE: &str = "Your metadata headers exceed the maximum allowed metadata size";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_test_bucket(&frontend, "contract-bucket");
    put_test_object(&frontend, "contract-bucket", "key", b"original");
    let (tx, rx) = std::sync::mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(HOST, move |obs| {
        let source = obs
            .source
            .upgrade()
            .expect("diagnostic retained through mapping");
        tx.send((obs, source)).unwrap();
    });
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let large = "v".repeat(2100);
    let huge = "p".repeat(9000);
    let user = ("x-amz-meta-u", large.as_str());
    let system = ("content-disposition", large.as_str());
    let condition = ("if-match", "*");
    let wrong_owner = ("x-amz-expected-bucket-owner", "999999999999");
    let bad_class = (CLASS, "private&<\"");
    let redirect = (REDIRECT, "private");
    let md5 = ("content-md5", "bad");
    let cases = [
        (
            vec![user, ("x-test-padding", huge.as_str()), wrong_owner],
            "HeaderSection",
            "RequestHeaderSectionTooLarge",
            "Your request header section exceeds the maximum allowed size.",
            "<MaxSizeAllowed>8192</MaxSizeAllowed>",
        ),
        (
            vec![system, user, ("x-amz-meta-foo", "bar"), wrong_owner],
            "UserSize",
            "MetadataTooLarge",
            TOO_LARGE,
            "<MaxSizeAllowed>2048</MaxSizeAllowed><Size>2107</Size>",
        ),
        (
            vec![system, condition, (REDIRECT, "bad")],
            "SystemSize",
            "MetadataTooLarge",
            TOO_LARGE,
            "<MaxSizeAllowed>2048</MaxSizeAllowed><Size>2153</Size>",
        ),
        (
            vec![("x-amz-meta-m", "=?BAD?Q?=-1?=")],
            "InvalidEncoding",
            "InvalidArgument",
            "Invalid header value.",
            "<ArgumentName>x-amz-meta-m</ArgumentName><ArgumentValue>=?BAD?Q?=-1?=</ArgumentValue>",
        ),
        (
            vec![("x-amz-meta-m", "=?BAD?B?YQ==Yg==?=")],
            "InvalidEncoding",
            "InvalidArgument",
            "Invalid header value.",
            "<ArgumentName>x-amz-meta-m</ArgumentName><ArgumentValue>=?BAD?B?YQ==Yg==?=</ArgumentValue>",
        ),
        (
            vec![("x-amz-meta-m", "=?BAD?Q?private?="), redirect, bad_class],
            "InvalidEncoding",
            "InvalidArgument",
            "Invalid header value.",
            "<ArgumentName>x-amz-meta-m</ArgumentName><ArgumentValue>=?BAD?Q?private?=</ArgumentValue>",
        ),
        (
            vec![(REDIRECT, "/ok"), (REDIRECT, "/private&\""), condition],
            "DuplicateRedirect",
            "InvalidArgument",
            "Only one header for website redirect location may be specified.",
            "<ArgumentName>x-amz-website-redirect-location</ArgumentName>\
            <ArgumentValue>/private&amp;\"</ArgumentValue>",
        ),
        (
            vec![(REDIRECT, ""), bad_class],
            "EmptyRedirect",
            "InvalidRedirectLocation",
            "The website redirect location must be non-empty.",
            "",
        ),
        (
            vec![bad_class, redirect, md5],
            "InvalidRedirect",
            "InvalidRedirectLocation",
            "The website redirect location must have a prefix of 'http://' or 'https://' or '/'.",
            "",
        ),
        (
            vec![bad_class, md5, ("x-amz-tagging", "a&a")],
            "InvalidStorageClass",
            "InvalidStorageClass",
            INVALID_CLASS,
            "<StorageClassRequested>private&amp;&lt;\"</StorageClassRequested>",
        ),
        (
            vec![(CLASS, "STANDARD"), (CLASS, "ONEZONE_IA"), bad_class],
            "DuplicateStorageClass",
            "InvalidStorageClass",
            INVALID_CLASS,
            "<StorageClassRequested>ONEZONE_IA</StorageClassRequested>",
        ),
        (
            vec![(CLASS, "FSX_ONTAP"), ("x-amz-tagging", "a=%23")],
            "DisallowedStorageClass",
            "InvalidArgument",
            "FSX_ONTAP is not allowed.",
            "<ArgumentName>x-amz-storage-class</ArgumentName>\
            <ArgumentValue>FSX_ONTAP</ArgumentValue>",
        ),
    ];
    let assert_unpublished = || {
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                .unwrap(),
            0
        );
        let get = contract_signed_get(&addr, &[]);
        let read = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &get, b""));
        assert_eq!(read.status, 200);
        assert_eq!(read.body, "original");
    };
    for streaming in [false, true] {
        for (headers, identity, code, message, detail) in &cases {
            let response =
                contract_validation_put(&frontend, &addr, streaming, PATH, headers).await;
            assert_eq!(response.status, 400, "{identity}: {}", response.body);
            let request_id = response.assert_xml_headers(HOST, None);
            let expected = format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code><Message>{message}</Message>\
                 {detail}<RequestId>{request_id}</RequestId><HostId>{HOST}</HostId></Error>"
            );
            assert_eq!(response.body, expected);
            let (obs, source) = rx.try_recv().unwrap();
            assert_eq!(obs.stage, "Validation");
            assert_eq!(obs.identity, format!("PutMetadata({identity})"));
            assert_eq!(&obs.source_code, code);
            assert!(obs
                .profile
                .contains(if streaming { "Streaming" } else { "Buffered" }));
            let diagnostic = format!("{source:?}");
            assert!(!diagnostic.contains("private"));
            assert!(!diagnostic.contains("YQ==Yg=="));
            assert!(!diagnostic.contains("=-1"));
            if *identity == "InvalidEncoding" {
                assert_unpublished();
            }
        }
        // AWS returned 500 for both nonempty words that yielded no bytes.
        // Exercise these here because the shared S3 harness aborts on 500.
        for word in ["=?UTF-8?B?!!!!?=", "=?UTF-8?Q?=-1?="] {
            let malformed = contract_validation_put(
                &frontend,
                &addr,
                streaming,
                PATH,
                &[("x-amz-meta-m", word)],
            )
            .await;
            assert_eq!(malformed.status, 500);
            let request_id = malformed.assert_xml_headers(HOST, None);
            assert_eq!(
                malformed.body,
                format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InternalError</Code>\
                     <Message>We encountered an internal error. Please try again.</Message>\
                     <RequestId>{request_id}</RequestId><HostId>{HOST}</HostId></Error>"
                )
            );
            let (obs, source) = rx.try_recv().unwrap();
            assert_eq!(obs.stage, "Validation");
            assert_eq!(obs.identity, "PutMetadata(EmptyDecodedWord)");
            assert_eq!(obs.source_code, "InternalError");
            assert!(obs
                .profile
                .contains(if streaming { "Streaming" } else { "Buffered" }));
            assert!(!format!("{source:?}").contains(word));
            assert_unpublished();
        }
        let enc = ("x-amz-server-side-encryption", "AES256");
        for (headers, status, code) in [
            (vec![bad_class, wrong_owner], 403, "AccessDenied"),
            (
                vec![redirect, redirect, enc, enc],
                400,
                "InvalidEncryptionAlgorithmError",
            ),
            (
                vec![redirect, redirect, condition, condition],
                400,
                "InvalidRequest",
            ),
            (vec![redirect, condition], 501, "NotImplemented"),
            (
                vec![bad_class, ("x-amz-trailer", "bad")],
                400,
                "InvalidRequest",
            ),
            (
                vec![
                    redirect,
                    ("x-amz-trailer", "x-amz-checksum-crc32"),
                    ("x-amz-checksum-crc32", "AAAAAA=="),
                ],
                400,
                "InvalidRequest",
            ),
            (vec![(CLASS, "STANDARD"), md5], 400, "InvalidDigest"),
        ] {
            let response =
                contract_validation_put(&frontend, &addr, streaming, PATH, &headers).await;
            assert_eq!(response.status, status, "{headers:?}: {}", response.body);
            assert!(
                response.body.contains(&format!("<Code>{code}</Code>")),
                "{}",
                response.body
            );
            assert_eq!(rx.try_recv().unwrap().0.source_code, code);
        }
        assert_unpublished();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_metadata_limits_preserve_payload_and_header_values() {
    const PATH: &str = "/contract-bucket/key";
    let tmp = test_util::tempdir();
    let frontend = setup_frontend(tmp.path());
    create_test_bucket(&frontend, "contract-bucket");
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let read = || {
        let get = contract_signed_get(&addr, &[]);
        ContractWireResponse::from_wire(&send_raw_http_request(&addr, &get, b""))
    };
    for streaming in [false, true] {
        let accepted = "é".repeat(511);
        let ok = contract_put_with_body(
            &frontend,
            &addr,
            streaming,
            PATH,
            &[("x-amz-meta-m", accepted.as_str())],
            b"original",
        )
        .await;
        assert_eq!(ok.status, 200, "{}", ok.body);
        for (count, size) in [(512, 2049), (513, 2053), (1023, 4093)] {
            let value = "é".repeat(count);
            let failed = contract_put_with_body(
                &frontend,
                &addr,
                streaming,
                PATH,
                &[("x-amz-meta-m", value.as_str())],
                b"replaced",
            )
            .await;
            assert_eq!(failed.status, 400, "{}", failed.body);
            assert!(failed.body.contains("<Code>MetadataTooLarge</Code>"));
            assert!(failed.body.contains(&format!("<Size>{size}</Size>")));
            assert_eq!(read().body, "original");
        }

        // Measure the signed lines independently, including the transport
        // fields added by the socket helper only for streaming PUT.
        let mut headers = vec![
            ("content-type", "text/plain"),
            ("content-type", "text/html"),
            ("x-amz-meta-a", "=?UTF-8?Q?hello_world?="),
            ("x-amz-meta-a", "=?UTF-8?B?dHdv?="),
            ("x-amz-meta-", "omitted"),
            ("x-amz-meta-stop", "=?UTF-8?Q?a=-1b?="),
            ("x-amz-meta-padded", "=?UTF-8?B?YQ==Yg==?="),
            ("x-amz-meta-unicode", "=?UTF-8?Q?=C3=A9=0Ab?="),
            ("x-amz-meta-ascii", "=?UTF-8?Q?a=0D=0Ab?="),
            ("content-encoding", ""),
            ("content-encoding", "gzip"),
            ("x-pad", ""),
        ];
        let request = contract_buffered_put_headers(PATH, b"accepted", &headers);
        let mut fixed = PATH.len()
            + request
                .header_iter()
                .map(|(k, v)| format!("{k}: {v}\r\n").len())
                .sum::<usize>();
        if streaming {
            fixed = fixed - "localhost".len()
                + addr.len()
                + "Content-Length: 8\r\nConnection: close\r\n".len();
        }
        let padding = "p".repeat(7987 - fixed);
        headers.last_mut().unwrap().1 = &padding[1..];
        let ok =
            contract_put_with_body(&frontend, &addr, streaming, PATH, &headers, b"accepted").await;
        assert_eq!(ok.status, 200, "{}", ok.body);
        headers.last_mut().unwrap().1 = &padding;
        let failed =
            contract_put_with_body(&frontend, &addr, streaming, PATH, &headers, b"replaced").await;
        assert_eq!(failed.status, 400, "{}", failed.body);
        assert!(failed
            .body
            .contains("<Code>RequestHeaderSectionTooLarge</Code>"));
        let object = read();
        assert_eq!(object.status, 200);
        assert_eq!(object.body, "accepted");
        assert_eq!(object.headers["content-type"], "text/plain");
        assert_eq!(object.headers["x-amz-meta-a"], "hello world,two");
        assert_eq!(object.headers["x-amz-meta-stop"], "a");
        assert_eq!(object.headers["x-amz-meta-padded"], "ab");
        assert_eq!(
            object.headers["x-amz-meta-unicode"],
            "=?UTF-8?Q?=C3=A9=0Ab?="
        );
        assert_eq!(object.headers["x-amz-meta-ascii"], "a  b");
        assert!(!object.headers.contains_key("content-encoding"));
        assert_eq!(object.headers["x-amz-missing-meta"], "1");
        assert!(!object.headers.contains_key("x-amz-meta-"));
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                .unwrap(),
            0
        );
    }
}
