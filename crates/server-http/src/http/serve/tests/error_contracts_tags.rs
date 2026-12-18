// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_inline_tag_rejections_are_bound_to_the_request_and_never_publish() {
    const HOST: &str = "contract-put-inline-tags";
    const PATH: &str = "/contract-bucket/key";
    const HEADER: &str = "x-amz-tagging";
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
            .expect("mapped failure retains its source");
        tx.send((obs, source)).unwrap();
    });
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let cases = [
        ("a=%23&a=\"", "InvalidHeader", "InvalidArgument",
         "The header 'x-amz-tagging' shall be encoded as UTF-8 then URLEncoded URL query parameters without tag name duplicates.",
         "<ArgumentName>x-amz-tagging</ArgumentName><ArgumentValue>a=%23&amp;a=\"</ArgumentValue>"),
        ("private=%FF&=1", "InvalidHeader", "InvalidArgument",
         "The header 'x-amz-tagging' shall be encoded as UTF-8 then URLEncoded URL query parameters without tag name duplicates.",
         "<ArgumentName>x-amz-tagging</ArgumentName><ArgumentValue>private=%FF&amp;=1</ArgumentValue>"),
        ("%ED%A0=1&%FF=2", "InvalidHeader", "InvalidArgument",
         "The header 'x-amz-tagging' shall be encoded as UTF-8 then URLEncoded URL query parameters without tag name duplicates.",
         "<ArgumentName>x-amz-tagging</ArgumentName><ArgumentValue>%ED%A0=1&amp;%FF=2</ArgumentValue>"),
        ("a=%ED%A0", "InvalidValue", "InvalidTag",
         "The TagValue you have provided is invalid", "<TagKey>a</TagKey><TagValue>�</TagValue>"),
        ("private%00=secret", "InvalidKey", "InvalidTag",
         "The TagKey you have provided is invalid", "<TagKey>private&#0;</TagKey>"),
        ("aws%3Aprivate=secret", "ReservedKey", "InvalidTag",
         "Your TagKey cannot be prefixed with aws:", "<TagKey>aws:private</TagKey>"),
        ("private=secret%23%26", "InvalidValue", "InvalidTag",
         "The TagValue you have provided is invalid", "<TagKey>private</TagKey><TagValue>secret#&amp;</TagValue>"),
        ("a&b&c&d&e&f&g&h&i&j&k", "TooMany", "BadRequest",
         "Object tags cannot be greater than 10", ""),
    ];
    for streaming in [false, true] {
        for (tagging, kind, code, message, detail) in cases {
            let response = contract_validation_put(
                &frontend,
                &addr,
                streaming,
                PATH,
                &[
                    (HEADER, tagging),
                    ("x-amz-acl", "bad"),
                    ("x-amz-server-side-encryption", "bad"),
                ],
            )
            .await;
            assert_eq!(response.status, 400, "{kind}: {}", response.body);
            let id = response.assert_xml_headers(HOST, None);
            assert_eq!(response.body, format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code><Message>{message}</Message>\
                 {detail}<RequestId>{id}</RequestId><HostId>{HOST}</HostId></Error>"
            ));
            let (obs, source) = rx.try_recv().unwrap();
            assert_eq!(obs.identity, format!("PutTags({kind})"));
            assert_eq!(obs.stage, "Validation");
            assert_eq!(obs.source_code, code);
            assert!(obs
                .profile
                .contains(if streaming { "Streaming" } else { "Buffered" }));
            let ServerError::PutTags(cause) = source.as_ref() else {
                panic!("unexpected diagnostic {source:?}")
            };
            assert_eq!(format!("{cause:?}"), kind);
        }
        let large = "z".repeat(2050);
        for (competing, status, code) in [
            (
                ("x-amz-expected-bucket-owner", "999999999999"),
                403,
                "AccessDenied",
            ),
            (("if-match", "*"), 501, "NotImplemented"),
            (("content-md5", "bad"), 400, "InvalidDigest"),
            (("x-amz-meta-x", large.as_str()), 400, "MetadataTooLarge"),
            (
                ("x-amz-website-redirect-location", "bad"),
                400,
                "InvalidRedirectLocation",
            ),
        ] {
            let response = contract_validation_put(
                &frontend,
                &addr,
                streaming,
                PATH,
                &[(HEADER, "a=b=c"), competing],
            )
            .await;
            assert_eq!(response.status, status, "{code}: {}", response.body);
            assert!(
                response.body.contains(&format!("<Code>{code}</Code>")),
                "{}",
                response.body
            );
            assert_eq!(rx.try_recv().unwrap().0.source_code, code);
        }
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
async fn scoped_put_inline_tags_survive_buffered_and_promoted_streaming_writes() {
    let tmp = test_util::tempdir();
    let frontend = setup_frontend(tmp.path());
    create_test_bucket(&frontend, "contract-bucket");
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    for (streaming, key) in [(false, "buffered"), (true, "streamed")] {
        let path = format!("/contract-bucket/{key}");
        let payload = vec![
            b'x';
            if streaming {
                storage::INTERNAL_SEGMENT_SIZE + 17
            } else {
                17
            }
        ];
        let response = contract_put_with_body(
            &frontend,
            &addr,
            streaming,
            &path,
            &[
                ("x-amz-tagging", "AWS%3Akey=a%3Db"),
                ("x-amz-tagging", "bad=%23"),
            ],
            &payload,
        )
        .await;
        assert_eq!(response.status, 200, "{key}: {}", response.body);
        let get = contract_signed_get_at(&addr, &format!("{path}?tagging="), &[]);
        let tags = ContractWireResponse::from_wire(&send_raw_http_request(&addr, &get, b""));
        assert_eq!(tags.status, 200, "{key}: {}", tags.body);
        assert_eq!(
            tags.body,
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
            <Tagging xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><TagSet><Tag>\
            <Key>AWS:key</Key><Value>a=b</Value></Tag></TagSet></Tagging>"
        );
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                .unwrap(),
            0
        );
    }
}
