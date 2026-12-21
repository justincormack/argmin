// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use aws_sdk_s3::types::{BucketVersioningStatus, VersioningConfiguration};
use s3_tests::{
    cleanup_versioned_bucket, err_status, raw_object_query, raw_object_with,
    shape::{assert_shape, error_response_headers, expected_error, shape},
    unique_bucket, SendRetryingOperationAborted, CTX,
};

async fn setup_bucket() -> String {
    let client = CTX.client();
    let bucket = unique_bucket();
    s3_tests::create_bucket(client, &bucket).await.unwrap();
    bucket
}

async fn cleanup(bucket: &str, keys: &[&str]) {
    let client = CTX.client();
    for key in keys {
        let _ = s3_tests::delete_object_retrying_operation_aborted(client, bucket, key).await;
    }
    s3_tests::delete_bucket_retrying_operation_aborted(client, bucket).await;
}

async fn setup_versioned_bucket() -> String {
    let client = CTX.client();
    let bucket = unique_bucket();
    s3_tests::create_bucket(client, &bucket).await.unwrap();
    client
        .put_bucket_versioning()
        .bucket(&bucket)
        .versioning_configuration(
            VersioningConfiguration::builder()
                .status(BucketVersioningStatus::Enabled)
                .build(),
        )
        .send_retrying_operation_aborted("enable range test bucket versioning")
        .await
        .unwrap();
    bucket
}

async fn put_object(
    bucket: &str,
    key: &str,
    body: &[u8],
) -> aws_sdk_s3::operation::put_object::PutObjectOutput {
    s3_tests::put_object_retrying_operation_aborted(CTX.client(), bucket, key, body.to_vec()).await
}

// ── Valid range variants ──────────────────────────────────────────────

#[test]
fn test_range_get_start_end() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let body = b"abcdefghijklmnopqrstuvwxyz";
        put_object(&bucket, "r", body).await;

        // bytes=0-4 → "abcde"
        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("r")
            .range("bytes=0-4")
            .send_retrying_operation_aborted("get range object")
            .await
            .unwrap();
        let data = resp.body.collect().await.unwrap().into_bytes();
        assert_eq!(&data[..], b"abcde");

        cleanup(&bucket, &["r"]).await;
    });
}

#[test]
fn test_range_get_from_start() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let body = b"abcdefghijklmnopqrstuvwxyz";
        put_object(&bucket, "r", body).await;

        // bytes=23- → "xyz" (last 3 bytes)
        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("r")
            .range("bytes=23-")
            .send_retrying_operation_aborted("get range object")
            .await
            .unwrap();
        let data = resp.body.collect().await.unwrap().into_bytes();
        assert_eq!(&data[..], b"xyz");

        cleanup(&bucket, &["r"]).await;
    });
}

#[test]
fn test_range_get_suffix() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let body = b"abcdefghijklmnopqrstuvwxyz";
        put_object(&bucket, "r", body).await;

        // bytes=-3 → last 3 bytes = "xyz"
        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("r")
            .range("bytes=-3")
            .send_retrying_operation_aborted("get range object")
            .await
            .unwrap();
        let data = resp.body.collect().await.unwrap().into_bytes();
        assert_eq!(&data[..], b"xyz");

        cleanup(&bucket, &["r"]).await;
    });
}

#[test]
fn test_range_get_suffix_exceeds_size() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let body = b"abcdefghijklmnopqrstuvwxyz"; // 26 bytes
        put_object(&bucket, "r", body).await;

        // bytes=-999 → suffix exceeds size, returns whole object
        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("r")
            .range("bytes=-999")
            .send_retrying_operation_aborted("get range object")
            .await
            .unwrap();
        let data = resp.body.collect().await.unwrap().into_bytes();
        assert_eq!(&data[..], body);

        cleanup(&bucket, &["r"]).await;
    });
}

#[test]
fn test_range_get_unsatisfiable() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let body = b"abcdefghijklmnopqrstuvwxyz"; // 26 bytes
        put_object(&bucket, "r", body).await;

        // bytes=100-200 → start past end of object → 416
        let result = client
            .get_object()
            .bucket(&bucket)
            .key("r")
            .range("bytes=100-200")
            .send_retrying_operation_aborted("get unsatisfiable range object")
            .await;
        assert_eq!(err_status(&result), 416);

        cleanup(&bucket, &["r"]).await;
    });
}

#[test]
fn test_range_get_from_start_unsatisfiable() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let body = b"abcdefghijklmnopqrstuvwxyz"; // 26 bytes
        put_object(&bucket, "r", body).await;

        // bytes=100- → start past end → 416
        let result = client
            .get_object()
            .bucket(&bucket)
            .key("r")
            .range("bytes=100-")
            .send_retrying_operation_aborted("get unsatisfiable range object")
            .await;
        assert_eq!(err_status(&result), 416);

        cleanup(&bucket, &["r"]).await;
    });
}

#[test]
fn test_range_get_if_match_returns_partial_content() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let body = b"abcdefghijklmnopqrstuvwxyz";
        let put = put_object(&bucket, "r", body).await;
        let etag = put.e_tag().unwrap().to_string();

        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("r")
            .range("bytes=0-4")
            .if_match(&etag)
            .send_retrying_operation_aborted("get range object")
            .await
            .unwrap();
        assert_eq!(resp.accept_ranges(), Some("bytes"));
        assert_eq!(resp.content_range(), Some("bytes 0-4/26"));
        assert_eq!(resp.content_length(), Some(5));
        let data = resp.body.collect().await.unwrap().into_bytes();
        assert_eq!(&data[..], b"abcde");

        cleanup(&bucket, &["r"]).await;
    });
}

#[test]
fn test_range_get_if_none_match_returns_not_modified() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let put = put_object(&bucket, "r", b"abcdefghijklmnopqrstuvwxyz").await;
        let etag = put.e_tag().unwrap().to_string();

        let result = client
            .get_object()
            .bucket(&bucket)
            .key("r")
            .range("bytes=0-4")
            .if_none_match(&etag)
            .send_retrying_operation_aborted("get not-modified range object")
            .await;
        assert_eq!(err_status(&result), 304);

        cleanup(&bucket, &["r"]).await;
    });
}

#[test]
fn test_range_get_if_match_mismatch_returns_precondition_failed() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        put_object(&bucket, "r", b"abcdefghijklmnopqrstuvwxyz").await;

        let result = client
            .get_object()
            .bucket(&bucket)
            .key("r")
            .range("bytes=0-4")
            .if_match("\"0000000000000000\"")
            .send_retrying_operation_aborted("get range object with failing precondition")
            .await;
        assert_eq!(err_status(&result), 412);

        cleanup(&bucket, &["r"]).await;
    });
}

#[test]
fn test_range_get_specific_version_returns_expected_slice_and_version_id() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_versioned_bucket().await;

        let put_v1 = put_object(&bucket, "r", b"abcdefghijklmnopqrstuvwxyz").await;
        let v1 = put_v1.version_id().unwrap().to_string();

        put_object(&bucket, "r", b"0123456789abcdefghijklmnopqrstuvwxyz").await;

        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("r")
            .version_id(&v1)
            .range("bytes=2-5")
            .send_retrying_operation_aborted("get range object version")
            .await
            .unwrap();
        assert_eq!(resp.version_id(), Some(v1.as_str()));
        assert_eq!(resp.content_range(), Some("bytes 2-5/26"));
        assert_eq!(resp.content_length(), Some(4));
        let data = resp.body.collect().await.unwrap().into_bytes();
        assert_eq!(&data[..], b"cdef");

        cleanup_versioned_bucket(client, &bucket).await;
    });
}

// ── Response shapes ─────────────────────────────────────────────────

#[test]
fn test_range_and_override_response_shape() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = unique_bucket();
        s3_tests::create_bucket(client, &bucket).await.unwrap();
        let key = "shape-range.txt";

        let put = raw_object_with(
            "PUT",
            &bucket,
            key,
            b"abcdefghij",
            &[("Content-Type", "application/octet-stream")],
        );
        assert_eq!(put.status, 200, "range fixture PUT failed: {put:?}");

        let range = raw_object_with("GET", &bucket, key, b"", &[("Range", "bytes=2-5")]);
        let range_captures = assert_shape(
            "GetObject range",
            &range,
            &shape()
                .status(206)
                .headers([
                    ("etag", "{etag}"),
                    ("last-modified", "{http_date}"),
                    ("accept-ranges", "bytes"),
                    ("content-range", "bytes 2-5/10"),
                    ("content-type", "application/octet-stream"),
                    ("x-amz-server-side-encryption", "AES256"),
                    ("content-length", "4"),
                    ("x-amz-request-id", "{request_id}"),
                    ("x-amz-id-2", "{host_id}"),
                ])
                .body("cdef"),
        );

        let overrides = raw_object_query(
            "GET",
            &bucket,
            key,
            "response-content-type=text%2Fhtml\
             &response-content-disposition=attachment%3B%20filename%3D%22override.txt%22",
        );
        let override_captures = assert_shape(
            "GetObject response overrides",
            &overrides,
            &shape()
                .status(200)
                .headers([
                    ("etag", "{etag}"),
                    ("last-modified", "{http_date}"),
                    ("accept-ranges", "bytes"),
                    ("content-type", "text/html"),
                    (
                        "content-disposition",
                        "attachment; filename=\"override.txt\"",
                    ),
                    ("x-amz-server-side-encryption", "AES256"),
                    ("content-length", "10"),
                    ("x-amz-request-id", "{request_id}"),
                    ("x-amz-id-2", "{host_id}"),
                ])
                .body("abcdefghij"),
        );
        assert_eq!(range_captures["etag"], override_captures["etag"]);

        s3_tests::delete_object_retrying_operation_aborted(client, &bucket, key)
            .await
            .expect("delete shape fixture");
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

/// Full error shape for a plain GET whose range starts past the end of the
/// object: 416 `InvalidRange` echoing the requested range and object size.
#[test]
fn test_get_object_invalid_range_error_shape() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let key = "range-416.txt";

        let put = raw_object_with("PUT", &bucket, key, b"abcdefghij", &[]);
        assert_eq!(put.status, 200, "range fixture PUT failed: {put:?}");

        let response = raw_object_with("GET", &bucket, key, b"", &[("Range", "bytes=5000-6000")]);
        assert_shape(
            "GetObject unsatisfiable range",
            &response,
            &shape()
                .status(416)
                .headers(error_response_headers())
                .body(expected_error::invalid_range("bytes=5000-6000", 10)),
        );

        cleanup(&bucket, &[key]).await;
    });
}

fn selection_get(bucket: &str, path: &str, headers: &[(&str, &str)]) -> s3_tests::RawResponse {
    s3_tests::send_signed_request(
        "GET",
        &format!("{}/{bucket}/{path}", CTX.endpoint()),
        b"",
        headers.iter().copied(),
    )
}

fn assert_selection_error(case: &str, response: &s3_tests::RawResponse, status: u16, fields: &str) {
    assert_shape(
        case,
        response,
        &shape()
            .status(status)
            .headers(error_response_headers())
            .body(format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error>{fields}<RequestId>{{request_id}}</RequestId><HostId>{{host_id}}</HostId></Error>"
            )),
    );
}

#[test]
fn test_get_selection_checksum_mode_validation_and_precedence() {
    const MODE: &str = "x-amz-checksum-mode";
    const INVALID: &str = "<Code>InvalidRequest</Code><Message>Value for x-amz-checksum-mode header is invalid.</Message>";
    const VERSION: &str =
        "<Code>InvalidArgument</Code><Message>Invalid version id specified</Message>\
        <ArgumentName>versionId</ArgumentName><ArgumentValue>bad</ArgumentValue>";
    let duplicate = |value| {
        format!(
            "<Code>InvalidArgument</Code><Message>Only one value may be specified.</Message>\
         <ArgumentName>x-amz-checksum-mode</ArgumentName><ArgumentValue>{value}</ArgumentValue>"
        )
    };

    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let put = raw_object_with(
            "PUT",
            &bucket,
            "k",
            b"hello",
            &[("x-amz-checksum-crc32", "NhCmhg==")],
        );
        let get = |path: &str, extra: &[(&str, &str)], values: &[&str]| {
            let mut headers = extra.to_vec();
            headers.extend(values.iter().map(|value| (MODE, *value)));
            selection_get(&bucket, path, &headers)
        };
        let mut errors = Vec::new();
        let mut successes = Vec::new();
        for (path, extra, status) in [
            ("k", &[][..], 200),
            ("k", &[("range", "bytes=0-")], 206),
            ("k?partNumber=1", &[], 206),
        ] {
            successes.push((path, status, get(path, extra, &["enabled"])));
            for (values, expected) in [
                (&["DISABLED"][..], INVALID.to_owned()),
                (&[""], INVALID.to_owned()),
                (&["ENABLED,ENABLED"], INVALID.to_owned()),
                (&["ENABLED", "ENABLED"], duplicate("ENABLED")),
                (&["ENABLED", ""], duplicate("")),
                // S3 echoes the UTF-8 wire bytes C3 A9 as two Latin-1 characters.
                (&["ENABLED", "é"], duplicate("\u{c3}\u{a9}")),
                (&["ENABLED", "café", "third"], duplicate("caf\u{c3}\u{a9}")),
                (&["bad", "b\"&<", "third"], duplicate("b\"&amp;&lt;")),
            ] {
                errors.push((
                    format!("{path} {extra:?} {values:?}"),
                    get(path, extra, values),
                    expected,
                ));
            }
        }

        let duplicate_mode = duplicate("second");
        for (values, mode_error) in [
            (&["DISABLED"][..], INVALID),
            (&["bad", "second", "third"], duplicate_mode.as_str()),
        ] {
            for (path, extra, expected) in [
                ("missing", &[][..], mode_error),
                ("k", &[("if-match", "\"different\"")], mode_error),
                ("k", &[("range", "bytes=99-")], mode_error),
                ("k?partNumber=2", &[], mode_error),
                ("k?versionId=bad", &[], mode_error),
                ("k?versionId=bad", &[("if-match", "*")], VERSION),
                ("k?versionId=bad", &[("if-modified-since", "junk")], VERSION),
                ("k?partNumber=abc", &[], "<Code>InvalidArgument</Code><Message>Part number must be an integer between 1 and 10000, inclusive</Message>\
                    <ArgumentName>partNumber</ArgumentName><ArgumentValue>abc</ArgumentValue>"),
                ("k?partNumber=2", &[("range", "bytes=99-")], "<Code>InvalidRequest</Code><Message>Cannot specify both Range header and partNumber query parameter</Message>"),
                ("k?response-content-type=%E2%82%AC", &[], "<Code>InvalidArgument</Code><Message>Header value cannot be represented using ISO-8859-1.</Message>\
                    <ArgumentName>response-content-type</ArgumentName><ArgumentValue>€</ArgumentValue>"),
                ("k", &[("x-amz-server-side-encryption", "AES256")], "<Code>InvalidArgument</Code><Message>x-amz-server-side-encryption header is not supported for this operation.</Message>\
                    <ArgumentName>x-amz-server-side-encryption</ArgumentName><ArgumentValue>AES256</ArgumentValue>"),
            ] {
                errors.push((
                    format!("{path} {extra:?} {values:?}"),
                    get(path, extra, values),
                    expected.to_owned(),
                ));
            }
        }
        cleanup(&bucket, &["k"]).await;
        assert_eq!(put.status, 200, "{put:?}");
        for (case, response, expected) in errors {
            assert_selection_error(&case, &response, 400, &expected);
        }
        for (path, status, response) in successes {
            assert_eq!(response.status, status, "{path} {response:?}");
            assert_eq!(response.body, "hello");
            assert_eq!(
                s3_tests::raw_response_header(&response, "x-amz-checksum-crc32"),
                Some("NhCmhg==")
            );
            assert_eq!(
                s3_tests::raw_response_header(&response, "x-amz-checksum-type"),
                Some("FULL_OBJECT")
            );
        }
    });
}

#[test]
fn test_get_signed_checksum_mode_tabs_use_sigv4_whitespace_normalization() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        for (value, status, code) in [
            ("ENABLED", 404, "NoSuchKey"),
            ("EN\tABLED", 400, "InvalidRequest"),
            ("ENABLED\tbad", 400, "InvalidRequest"),
            ("\tENABLED", 404, "NoSuchKey"),
            ("ENABLED\t", 404, "NoSuchKey"),
        ] {
            let response = selection_get(&bucket, "missing", &[("x-amz-checksum-mode", value)]);
            assert_eq!(response.status, status, "{value:?}: {response:?}");
            assert!(
                response.body.contains(&format!("<Code>{code}</Code>")),
                "{value:?}: {response:?}"
            );
        }
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_get_selection_error_shape_and_precedence() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        put_object(&bucket, "k", b"abcde").await;
        // Literal documents keep these assertions independent of the server's formatters.
        let part = |value: &str| {
            format!(
            "<Code>InvalidArgument</Code><Message>Part number must be an integer between 1 and 10000, inclusive</Message>\
             <ArgumentName>partNumber</ArgumentName><ArgumentValue>{value}</ArgumentValue>"
        )
        };
        let bad_part = part("abc");
        let override_error = "<Code>InvalidArgument</Code><Message>Header value cannot be represented using ISO-8859-1.</Message>\
                              <ArgumentName>response-content-type</ArgumentName><ArgumentValue>€</ArgumentValue>";
        let failed = "<Code>PreconditionFailed</Code><Message>At least one of the pre-conditions you specified did not hold</Message><Condition>If-Match</Condition>";
        let mismatch = [("if-match", "\"missing\"")];
        let mut responses = Vec::new();
        let mut check = |path, headers: &[(&str, &str)], status, fields: &str| {
            responses.push((
                path,
                selection_get(&bucket, path, headers),
                status,
                fields.to_owned(),
            ));
        };
        check("k?partNumber=10001", &[], 400, &part("10001"));
        check("k?partNumber=%22%26%3C", &[], 400, &part("\"&amp;&lt;"));
        check("k?partNumber=abc&versionId=bad", &[], 400, &bad_part);
        check("missing?partNumber=abc", &[], 400, &bad_part);
        check("k?partNumber=abc&versionId=bad", &mismatch, 400,
            "<Code>InvalidArgument</Code><Message>Invalid version id specified</Message><ArgumentName>versionId</ArgumentName><ArgumentValue>bad</ArgumentValue>");
        let competing = "k?response-content-type=%E2%82%AC&partNumber=abc";
        check(competing, &[], 400, &bad_part);
        check(
            competing,
            &[("if-modified-since", "junk")],
            400,
            override_error,
        );
        check(competing, &[("range", "garbage")], 400,
            "<Code>InvalidRequest</Code><Message>Cannot specify both Range header and partNumber query parameter</Message>");
        check("k?response-content-type=%E2%82%AC&response-cache-control=%E2%82%AC", &[], 400,
            "<Code>InvalidArgument</Code><Message>Header value cannot be represented using ISO-8859-1.</Message><ArgumentName>response-cache-control</ArgumentName><ArgumentValue>€</ArgumentValue>");
        check("k?partNumber=abc", &[("x-amz-server-side-encryption-customer-algorithm", "AES256")], 400,
            "<Code>InvalidArgument</Code><Message>Requests specifying Server Side Encryption with Customer provided keys must provide an appropriate secret key.</Message><ArgumentName>x-amz-server-side-encryption</ArgumentName>");
        for (owner, echoed) in [
            ("123", "123"),
            ("12345678901-", "12345678901-"),
            ("1234567890.a", "1234567890.a"),
            ("1234567890 a", "1234567890 a"),
            ("12345678901_", "12345678901_"),
            ("", ""),
            ("1234567890é", "1234567890Ã©"),
            ("abc<&\"", "abc&lt;&amp;\""),
        ] {
            check("k?partNumber=abc", &[("x-amz-expected-bucket-owner", owner)], 400,
                &format!("<Code>InvalidBucketOwnerAWSAccountID</Code><Message>The value of the expected bucket owner parameter must be an AWS Account ID... [{echoed}]</Message>"));
        }
        for owner in ["000000000000", "abcdefghijkl", "1234567890Ab"] {
            check(
                "k?partNumber=abc",
                &[("x-amz-expected-bucket-owner", owner)],
                403,
                "<Code>AccessDenied</Code><Message>Access Denied</Message>",
            );
        }
        check("k?response-content-type=a&%72esponse-content-type=%E2%82%AC&response-content-type=%E2%98%83", &[], 400, override_error);
        check("k?response-cache-control=a&response-cache-control=%E2%82%AC", &[], 400,
            "<Code>InvalidArgument</Code><Message>Header value cannot be represented using ISO-8859-1.</Message><ArgumentName>response-cache-control</ArgumentName><ArgumentValue>€</ArgumentValue>");
        check("k?%70artNumber=2&partNumber=1", &[], 416,
            "<Code>InvalidPartNumber</Code><Message>The requested partnumber is not satisfiable</Message><PartNumberRequested>2</PartNumberRequested><ActualPartCount>1</ActualPartCount>");
        check("k?partNumber=2&response-content-type=text/plain", &[], 416,
            "<Code>InvalidPartNumber</Code><Message>The requested partnumber is not satisfiable</Message><PartNumberRequested>2</PartNumberRequested><ActualPartCount>1</ActualPartCount>");
        check("k?response-content-type=text/plain", &[("range", "bytes=0099-")], 416,
            "<Code>InvalidRange</Code><Message>The requested range is not satisfiable</Message><RangeRequested>bytes=99-</RangeRequested><ActualObjectSize>5</ActualObjectSize>");
        check("k?partNumber=2", &mismatch, 412, failed);
        check("k", &[mismatch[0], ("range", "bytes=99-")], 412, failed);
        check("missing?partNumber=2", &[], 404,
            "<Code>NoSuchKey</Code><Message>The specified key does not exist.</Message><Key>missing</Key>");
        for (query, fields) in [
            ("response-content-type=text/plain", "<Code>InvalidRequest</Code><Message>Request specific response headers cannot be used for anonymous GET requests.</Message>"),
            ("response-content-type=%E2%82%AC", override_error),
            ("response-content-type=a&response-content-type=%E2%82%AC", override_error),
            ("response-content-type=%ED%A0%80", "<Code>InvalidArgument</Code><Message>Header value cannot be represented using ISO-8859-1.</Message><ArgumentName>response-content-type</ArgumentName><ArgumentValue>�</ArgumentValue>"),
            ("partNumber=+1", &part(" 1")),
            ("partNumber=%ED%A0%80", &part("�")),
            ("response-content-type=text/plain&partNumber=abc", &bad_part),
        ] {
            responses.push((query, s3_tests::raw_anonymous("GET", &bucket, "k", Some(query)), 400, fields.to_owned()));
        }
        cleanup(&bucket, &["k"]).await;
        for (path, response, status, fields) in responses {
            assert_selection_error(path, &response, status, &fields);
        }
    });
}

#[test]
fn test_get_selection_success_and_ignored_ranges() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        put_object(&bucket, "k", b"abcde").await;
        put_object(&bucket, "empty", b"").await;
        let mut responses = Vec::new();
        let mut check = |key, query, headers: &[(&str, &str)], status, body, range| {
            let path = format!("{key}?{query}response-content-type=text%2Fplain&response-content-type=other&response-cache-control=a%00b%7Fc%09d");
            let response = selection_get(&bucket, &path, headers);
            responses.push((format!("{path} {headers:?}"), response, status, body, range));
        };
        for range in [
            "bytes=3-1",
            "bytes=+1-2",
            "bytes=1-+2",
            "bytes=-+2",
            "bytes=1-2,3-4",
            "bytes=9223372036854775808-",
            "bytes=1-9223372036854775808",
        ] {
            check("k", "", &[("range", range)], 200, "abcde", None);
        }
        check(
            "k",
            "",
            &[("range", "bytes=1-9223372036854775807")],
            206,
            "bcde",
            Some("bytes 1-4/5"),
        );
        check(
            "k",
            "",
            &[("range", "bytes=1-2"), ("range", "bytes=3-")],
            206,
            "bc",
            Some("bytes 1-2/5"),
        );
        for query in [
            "partNumber=%2B001&",
            "partNumber=1&partNumber=2&",
            "partNumber=%2B1&%70artNumber=2&",
            "partNumber=%EF%BC%91&",
            "partNumber=%D9%A1&",
        ] {
            check("k", query, &[], 206, "abcde", Some("bytes 0-4/5"));
        }
        check("empty", "partNumber=1&", &[], 200, "", None);
        cleanup(&bucket, &["k", "empty"]).await;
        for (case, response, status, body, range) in responses {
            assert_eq!(response.status, status, "{case} {response:?}");
            assert_eq!(response.body, body, "{case}");
            let header = |name| s3_tests::raw_response_header(&response, name);
            assert_eq!(header("content-range"), range, "{case}");
            assert_eq!(header("content-type"), Some("text/plain"), "{case}");
            assert_eq!(header("cache-control"), Some("a b c\td"), "{case}");
        }
    });
}

#[test]
fn test_get_selection_invalid_version_requires_listing_permission() {
    use s3_tests::{eventually_raw_alt_object_status, raw_alt_object_request, RawAltObjectRequest};

    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let plain = RawAltObjectRequest::new("GET", &bucket, "missing").query("versionId=bad");
        let conditional = plain.extra_headers(&[("if-match", "*")]);
        let anonymous = s3_tests::raw_anonymous("GET", &bucket, "missing", Some("versionId=bad"));
        let private = raw_alt_object_request(plain);
        let part = raw_alt_object_request(plain.query("versionId=bad&partNumber=abc"));
        let mut checks = Vec::new();
        for (action, allowed, denied) in [
            ("ListBucket", plain, conditional),
            ("ListBucketVersions", conditional, plain),
        ] {
            let policy = serde_json::json!({
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Principal": {"AWS": format!("arn:aws:iam::{}:root", CTX.alt_account_id())},
                    "Action": format!("s3:{action}"),
                    "Resource": format!("arn:aws:s3:::{bucket}"),
                }],
            });
            CTX.client()
                .put_bucket_policy()
                .bucket(&bucket)
                .policy(policy.to_string())
                .send_retrying_operation_aborted("allow only the selected listing action")
                .await
                .unwrap();
            let visible = eventually_raw_alt_object_status(action, allowed, 400, None).await;
            checks.push((action, visible, raw_alt_object_request(denied)));
        }
        let ignored_date =
            raw_alt_object_request(plain.extra_headers(&[("if-modified-since", "junk")]));
        cleanup(&bucket, &[]).await;
        for response in [private, anonymous] {
            assert_eq!(response.status, 403, "{response:?}");
            assert!(response.body.contains("<Code>AccessDenied</Code>"));
        }
        assert_eq!(part.status, 400);
        assert!(part
            .body
            .contains("<ArgumentName>partNumber</ArgumentName>"));
        for (action, visible, hidden) in checks {
            assert!(
                visible
                    .body
                    .contains("<ArgumentName>versionId</ArgumentName>"),
                "{action} {visible:?}"
            );
            assert_eq!(hidden.status, 403, "{action} {hidden:?}");
            assert!(hidden.body.contains("<Code>AccessDenied</Code>"));
        }
        assert_eq!(ignored_date.status, 400, "{ignored_date:?}");
        assert!(ignored_date
            .body
            .contains("<ArgumentName>versionId</ArgumentName>"));
    });
}

#[test]
fn test_get_selection_encoded_version_and_override_names() {
    s3_tests::run(async {
        let bucket = setup_versioned_bucket().await;
        let first = put_object(&bucket, "k", b"first").await;
        let second = put_object(&bucket, "k", b"second").await;
        let v1 = first.version_id().unwrap();
        let v2 = second.version_id().unwrap();
        let mut responses = Vec::new();
        for query in [
            format!("%76ersionId={v1}"),
            format!("version%49d={v1}"),
            format!("%76ersionId={v1}&versionId={v2}"),
            format!("versionId={v1}&version%49d={v2}"),
        ] {
            let path = format!(
                "k?{query}&%72esponse-content-type=text%2Fplain&response-content-type=other"
            );
            let get = |etag| selection_get(&bucket, &path, &[("if-match", etag)]);
            responses.push((
                query,
                get(first.e_tag().unwrap()),
                get(second.e_tag().unwrap()),
            ));
        }
        cleanup_versioned_bucket(CTX.client(), &bucket).await;
        for (query, matched, rejected) in responses {
            assert_eq!(matched.status, 200, "{query} {matched:?}");
            assert_eq!(matched.body, "first", "{query}");
            assert_eq!(
                s3_tests::raw_response_header(&matched, "x-amz-version-id"),
                Some(v1)
            );
            assert_eq!(
                s3_tests::raw_response_header(&matched, "content-type"),
                Some("text/plain")
            );
            assert_eq!(rejected.status, 412, "{query} {rejected:?}");
            assert!(rejected.body.contains("<Condition>If-Match</Condition>"));
        }
    });
}

#[test]
fn test_get_selection_empty_suffix_preserves_full_response() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let put = raw_object_with("PUT", &bucket, "empty", b"", &[]);
        let path = "empty?response-content-type=text%2Fplain";
        let full = selection_get(&bucket, path, &[("x-amz-checksum-mode", "ENABLED")]);
        let successes = ["bytes=-1", "bytes=-999"].map(|range| {
            selection_get(
                &bucket,
                path,
                &[("range", range), ("x-amz-checksum-mode", "ENABLED")],
            )
        });
        let failures = ["bytes=-0", "bytes=0-0", "bytes=0-"]
            .map(|range| (range, selection_get(&bucket, path, &[("range", range)])));
        let mismatch = selection_get(
            &bucket,
            path,
            &[("range", "bytes=-1"), ("if-match", "\"other\"")],
        );
        cleanup(&bucket, &["empty"]).await;
        assert_eq!(put.status, 200);
        assert_eq!(full.status, 200);
        for response in successes {
            assert_eq!(response.status, 200, "{response:?}");
            assert_eq!(response.body, "");
            assert_eq!(
                s3_tests::raw_response_header(&response, "content-range"),
                None
            );
            assert_eq!(
                s3_tests::raw_response_header(&response, "content-type"),
                Some("text/plain")
            );
            for name in [
                "content-length",
                "etag",
                "accept-ranges",
                "x-amz-checksum-crc64nvme",
                "x-amz-checksum-type",
            ] {
                let expected = s3_tests::raw_response_header(&full, name)
                    .unwrap_or_else(|| panic!("missing {name} in full GET"));
                assert_eq!(
                    s3_tests::raw_response_header(&response, name),
                    Some(expected),
                    "{name}"
                );
            }
        }
        assert_eq!(mismatch.status, 412, "{mismatch:?}");
        for (range, response) in failures {
            assert_shape(range, &response, &shape().status(416).headers(error_response_headers()).body(format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InvalidRange</Code>\
                 <Message>The requested range is not satisfiable</Message><RangeRequested>{range}</RangeRequested>\
                 <ActualObjectSize>0</ActualObjectSize><RequestId>{{request_id}}</RequestId><HostId>{{host_id}}</HostId></Error>"
            )));
        }
    });
}

const MISSING_KEY: &str =
    "<Code>NoSuchKey</Code><Message>The specified key does not exist.</Message>";
const MISSING_VERSION: &str =
    "<Code>NoSuchVersion</Code><Message>The specified version does not exist.</Message>";

fn assert_get_marker(response: &s3_tests::RawResponse, key: &str, version: &str, explicit: bool) {
    let mut expected = shape()
        .headers(error_response_headers())
        .header("x-amz-delete-marker", "true")
        .header("x-amz-version-id", version);
    let fields = if explicit {
        expected = expected
            .status(405)
            .header("allow", "DELETE")
            .header("last-modified", "{http_date}");
        "<Code>MethodNotAllowed</Code><Message>The specified method is not allowed against this resource.</Message>\
         <Method>GET</Method><ResourceType>DeleteMarker</ResourceType>".to_string()
    } else {
        expected = expected.status(404);
        format!("{MISSING_KEY}<Key>{key}</Key>")
    };
    let body = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error>{fields}<RequestId>{{request_id}}</RequestId><HostId>{{host_id}}</HostId></Error>"
    );
    assert_shape("GetObject delete marker", response, &expected.body(body));
}

#[test]
fn test_get_discovery_versions_and_markers_precede_conditions_and_selection_bounds() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_versioned_bucket().await;
        let original = put_object(&bucket, "dead", b"original").await;
        let live = original.version_id().unwrap();
        let mut missing = Vec::new();
        let mut markers = Vec::new();
        for suspended in [false, true] {
            if suspended {
                client
                    .put_bucket_versioning()
                    .bucket(&bucket)
                    .versioning_configuration(
                        VersioningConfiguration::builder()
                            .status(BucketVersioningStatus::Suspended)
                            .build(),
                    )
                    .send_retrying_operation_aborted("suspend versioning for a null marker")
                    .await
                    .unwrap();
            }
            let deleted =
                s3_tests::delete_object_retrying_operation_aborted(client, &bucket, "dead")
                    .await
                    .unwrap();
            let marker = deleted.version_id().unwrap();
            let query = format!("versionId={marker}");
            for (extra, headers) in [
                ("", &[][..]),
                ("", &[("range", "bytes=99-"), ("if-match", "*")]),
                ("&partNumber=9", &[("if-none-match", "*")]),
            ] {
                let get = |key: &str, query: &str| {
                    selection_get(
                        &bucket,
                        &format!("{key}?response-content-type=text/plain{query}{extra}"),
                        headers,
                    )
                };
                markers.push((
                    suspended,
                    marker.to_owned(),
                    get("dead", ""),
                    get("dead", &format!("&{query}")),
                ));
                missing.push((get("absent", ""), format!("{MISSING_KEY}<Key>absent</Key>")));
                missing.push((
                    get("absent", &format!("&versionId={live}")),
                    format!("{MISSING_VERSION}<Key>absent</Key><VersionId>{live}</VersionId>"),
                ));
            }
        }
        // A historical marker must still return 405 after the key becomes live again.
        put_object(&bucket, "dead", b"new").await;
        let first_marker = &markers[0].1;
        let historical = selection_get(&bucket, &format!("dead?versionId={first_marker}"), &[]);
        let original_read = selection_get(&bucket, &format!("dead?versionId={live}"), &[]);
        for (path, fields) in [
            (
                "%22%3C%3E%26?versionId=null",
                format!("{MISSING_VERSION}<Key>\"&lt;&gt;&amp;</Key><VersionId>null</VersionId>"),
            ),
            ("%F0%9F%98%80%01", format!("{MISSING_KEY}<Key>😀&#1;</Key>")),
        ] {
            missing.push((selection_get(&bucket, path, &[]), fields));
        }
        cleanup_versioned_bucket(client, &bucket).await;
        assert_eq!(original_read.body, "original");
        assert_get_marker(&historical, "dead", first_marker, true);
        for (suspended, version, current, explicit) in markers {
            assert_eq!(version == "null", suspended);
            assert_get_marker(&current, "dead", &version, false);
            assert_get_marker(&explicit, "dead", &version, true);
        }
        for (response, fields) in missing {
            assert_selection_error("missing GET", &response, 404, &fields);
        }
    });
}

#[test]
fn test_get_discovery_list_bucket_controls_marker_and_version_disclosure() {
    use s3_tests::{eventually_raw_alt_object_status, raw_alt_object_request, RawAltObjectRequest};
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_versioned_bucket().await;
        let deleted = s3_tests::delete_object_retrying_operation_aborted(client, &bucket, "dead")
            .await
            .unwrap();
        let marker = deleted.version_id().unwrap();
        let query = format!("versionId={marker}");
        let current = RawAltObjectRequest::new("GET", &bucket, "dead");
        let explicit = current.query(&query).extra_headers(&[("if-match", "*")]);
        let absent = RawAltObjectRequest::new("GET", &bucket, "absent").query("versionId=null");
        let anonymous = s3_tests::raw_anonymous("GET", &bucket, "dead", Some(&query));
        let check = async |allow_list: bool| {
            let actions = if allow_list {
                vec!["s3:ListBucket"]
            } else {
                vec![
                    "s3:ListBucketVersions",
                    "s3:GetObject",
                    "s3:GetObjectVersion",
                ]
            };
            let policy = serde_json::json!({
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Principal": {"AWS": format!("arn:aws:iam::{}:root", CTX.alt_account_id())},
                    "Action": actions,
                    "Resource": [format!("arn:aws:s3:::{bucket}"), format!("arn:aws:s3:::{bucket}/*")],
                }],
            });
            client
                .put_bucket_policy()
                .bucket(&bucket)
                .policy(policy.to_string())
                .send_retrying_operation_aborted("change GET disclosure permission")
                .await
                .unwrap();
            // Wait for the listing permission independently of marker handling.
            let missing = eventually_raw_alt_object_status(
                "missing version",
                absent,
                if allow_list { 404 } else { 403 },
                None,
            )
            .await;
            [
                missing,
                raw_alt_object_request(current),
                raw_alt_object_request(explicit),
            ]
        };
        let [missing, current_marker, marker_version] = check(true).await;
        let hidden = check(false).await;
        cleanup_versioned_bucket(client, &bucket).await;
        assert_selection_error(
            "visible version",
            &missing,
            404,
            &format!("{MISSING_VERSION}<Key>absent</Key><VersionId>null</VersionId>"),
        );
        assert_get_marker(&current_marker, "dead", marker, false);
        assert_get_marker(&marker_version, "dead", marker, true);
        assert_selection_error("anonymous marker", &anonymous, 403, GENERIC_DENIAL);
        for response in hidden {
            assert_hidden_alt_get(&response, &bucket, "s3:ListBucket");
        }
    });
}

fn assert_hidden_alt_get(response: &s3_tests::RawResponse, bucket: &str, action: &str) {
    // AWS Organizations membership determines whether S3 includes
    // the caller and action. Neither form discloses marker metadata.
    let caller = denied_principal(response, CTX.alt_account_id());
    if std::env::var_os("S3_TEST_ENDPOINT").is_none() {
        assert!(caller.is_none(), "no organization relationship in Argmin");
    }
    let fields = match caller {
        Some(principal) => format!(
            "<Code>AccessDenied</Code><Message>User: {principal} is not authorized to perform: \
             {action} on resource: \"arn:aws:s3:::{bucket}\" because no resource-based policy \
             allows the {action} action</Message>"
        ),
        None => GENERIC_DENIAL.to_string(),
    };
    assert_selection_error("hidden GET", response, 403, &fields);
}

const GENERIC_DENIAL: &str = "<Code>AccessDenied</Code><Message>Access Denied</Message>";

fn denied_principal<'a>(response: &'a s3_tests::RawResponse, account: &str) -> Option<&'a str> {
    let principal = response
        .body
        .split_once("<Message>User: ")?
        .1
        .split_once(" is not authorized")?
        .0;
    assert!(
        principal == account || principal.starts_with(&format!("arn:aws:iam::{account}:")),
        "unexpected caller {principal}"
    );
    Some(principal)
}

#[test]
fn test_get_discovery_owner_list_deny_overrides_default_access() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_versioned_bucket().await;
        put_object(&bucket, "live", b"live").await;
        let deleted = s3_tests::delete_object_retrying_operation_aborted(client, &bucket, "dead")
            .await
            .unwrap();
        let marker = deleted.version_id().unwrap();
        let policy = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Deny",
                "Principal": "*",
                "Action": "s3:ListBucket",
                "Resource": format!("arn:aws:s3:::{bucket}"),
            }, {
                "Effect": "Deny",
                "Principal": "*",
                "Action": "s3:ListBucketVersions",
                "Resource": format!("arn:aws:s3:::{bucket}"),
                "Condition": {"Null":{"s3:prefix":"true"}},
            }],
        });
        client
            .put_bucket_policy()
            .bucket(&bucket)
            .policy(policy.to_string())
            .send_retrying_operation_aborted("deny discovery to the owner")
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        let absent = loop {
            let result = selection_get(&bucket, "absent", &[]);
            if result.status == 403 || tokio::time::Instant::now() >= deadline {
                break result;
            }
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        };
        let denied = [
            absent,
            selection_get(&bucket, "absent?versionId=null", &[("range", "bytes=1-")]),
            selection_get(&bucket, "dead?partNumber=1", &[]),
            selection_get(
                &bucket,
                &format!("dead?versionId={marker}"),
                &[("if-match", "*")],
            ),
        ];
        let conditional = selection_get(
            &bucket,
            "absent?versionId=bad",
            &[("if-modified-since", "junk")],
        );
        let live = selection_get(&bucket, "live", &[]);
        client
            .delete_bucket_policy()
            .bucket(&bucket)
            .send_retrying_operation_aborted("restore listing")
            .await
            .unwrap();
        cleanup_versioned_bucket(client, &bucket).await;
        assert_eq!(live.body, "live");
        assert_list_deny(&conditional, &bucket, "s3:ListBucketVersions");
        for response in &denied {
            assert_list_deny(response, &bucket, "s3:ListBucket");
        }
    });
}

fn assert_list_deny(response: &s3_tests::RawResponse, bucket: &str, action: &str) {
    let principal =
        denied_principal(response, CTX.account_id()).expect("owner denial must identify caller");
    let fields = format!(
        "<Code>AccessDenied</Code><Message>User: {principal} is not authorized to perform: \
         {action} on resource: \"arn:aws:s3:::{bucket}\" with an explicit deny in a resource-based policy</Message>"
    );
    assert_selection_error("owner listing denial", response, 403, &fields);
}

#[test]
fn test_get_discovery_prefix_uses_decoded_key_for_denies_and_grants() {
    use s3_tests::{eventually_raw_alt_object_status, RawAltObjectRequest};
    const INVALID_VERSION: &str =
        "<Code>InvalidArgument</Code><Message>Invalid version id specified</Message>\
        <ArgumentName>versionId</ArgumentName><ArgumentValue>bad</ArgumentValue>";
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_versioned_bucket().await;
        // Match the entire decoded key, including a space, plus and percent sign.
        let mut cases = Vec::new();
        for folder in ["folder", "other"] {
            let dead = format!("{folder}/dead +%");
            let absent = format!("{folder}/absent +%");
            let marker = s3_tests::delete_object_retrying_operation_aborted(client, &bucket, &dead)
                .await
                .unwrap()
                .version_id()
                .unwrap()
                .to_owned();
            cases.push((dead, absent, marker));
        }
        let policy = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Deny",
                "Principal": {"AWS": format!("arn:aws:iam::{}:root", CTX.account_id())},
                "Action": ["s3:ListBucket", "s3:ListBucketVersions"],
                "Resource": format!("arn:aws:s3:::{bucket}"),
                "Condition": {"StringEquals": {"s3:prefix": ["folder/dead +%", "folder/absent +%"]}},
            }, {
                "Effect": "Allow",
                "Principal": {"AWS": format!("arn:aws:iam::{}:root", CTX.alt_account_id())},
                "Action": ["s3:ListBucket", "s3:ListBucketVersions"],
                "Resource": format!("arn:aws:s3:::{bucket}"),
                "Condition": {"StringLike": {"s3:prefix": "folder/*"}},
            }]
        });
        client
            .put_bucket_policy()
            .bucket(&bucket)
            .policy(policy.to_string())
            .send_retrying_operation_aborted("restrict discovery to the requested key")
            .await
            .unwrap();
        let mut checks = Vec::new();
        for (dead, absent, marker) in &cases {
            let matched = dead.starts_with("folder/");
            if matched {
                eventually_raw_alt_object_status(
                    "prefix grant",
                    RawAltObjectRequest::new("GET", &bucket, absent),
                    404,
                    None,
                )
                .await;
            }
            for alt in [false, true] {
                let get = |key: &str, query: &str, headers: &[(&str, &str)]| {
                    let url = s3_tests::object_url(
                        CTX.endpoint(),
                        &bucket,
                        key,
                        (!query.is_empty()).then_some(query),
                    );
                    if alt {
                        s3_tests::send_signed_request_with_credentials(
                            "GET",
                            &url,
                            b"",
                            headers.iter().copied(),
                            s3_tests::raw_alt_credentials(),
                        )
                    } else {
                        s3_tests::send_signed_request("GET", &url, b"", headers.iter().copied())
                    }
                };
                let conditional = [("if-match", "*")];
                let reads = [
                    get(absent, "", &[]),
                    get(absent, "versionId=null", &conditional),
                    get(dead, "", &[("range", "bytes=10-")]),
                    get(
                        dead,
                        &format!("versionId={marker}&partNumber=2"),
                        &conditional,
                    ),
                    get(absent, "versionId=bad", &[]),
                ];
                let malformed = [
                    get(absent, "versionId=bad", &conditional),
                    get(absent, "versionId=bad", &[("if-modified-since", "junk")]),
                ];
                checks.push((dead, absent, marker, alt, matched, reads, malformed));
            }
        }
        client
            .delete_bucket_policy()
            .bucket(&bucket)
            .send_retrying_operation_aborted("restore listing")
            .await
            .unwrap();
        cleanup_versioned_bucket(client, &bucket).await;
        for (dead, absent, marker, alt, matched, reads, malformed) in checks {
            // The same prefix denies the owner and grants the alternate account.
            let can_discover = alt == matched;
            if can_discover {
                let [key, version, current, explicit, invalid] = &reads;
                assert_selection_error(
                    "missing key",
                    key,
                    404,
                    &format!("{MISSING_KEY}<Key>{absent}</Key>"),
                );
                assert_selection_error(
                    "missing version",
                    version,
                    404,
                    &format!("{MISSING_VERSION}<Key>{absent}</Key><VersionId>null</VersionId>"),
                );
                assert_get_marker(current, dead, marker, false);
                assert_get_marker(explicit, dead, marker, true);
                assert_selection_error("invalid version", invalid, 400, INVALID_VERSION);
            } else {
                for response in &reads {
                    if alt {
                        assert_hidden_alt_get(response, &bucket, "s3:ListBucket");
                    } else {
                        assert_list_deny(response, &bucket, "s3:ListBucket");
                    }
                }
            }
            // Conditional malformed versions check ListBucketVersions with
            // no prefix, even when the date header is ignored.
            for response in malformed {
                if alt {
                    assert_hidden_alt_get(&response, &bucket, "s3:ListBucketVersions");
                } else {
                    assert_selection_error(
                        "conditional invalid version",
                        &response,
                        400,
                        INVALID_VERSION,
                    );
                }
            }
        }
    });
}

#[test]
fn test_get_authorization_missing_bucket_precedes_selection_and_owner() {
    s3_tests::run(async {
        let bucket = unique_bucket();
        let missing = format!(
            "<Code>NoSuchBucket</Code><Message>The specified bucket does not exist</Message>\
             <BucketName>{bucket}</BucketName>"
        );
        for (path, headers) in [
            ("key", vec![]),
            ("key", vec![("x-amz-expected-bucket-owner", "bad")]),
            (
                "key",
                vec![("x-amz-expected-bucket-owner", CTX.alt_account_id())],
            ),
            ("key", vec![("x-amz-checksum-mode", "bad")]),
            ("key", vec![("x-amz-server-side-encryption", "AES256")]),
            (
                "key",
                vec![("x-amz-server-side-encryption-customer-algorithm", "AES256")],
            ),
            ("key", vec![("range", "bytes=99-")]),
            ("key?partNumber=1", vec![]),
            ("key?partNumber=bad", vec![("if-match", "*")]),
            ("key?versionId=bad", vec![]),
            ("key?versionId=bad", vec![("if-match", "*")]),
        ] {
            assert_selection_error(path, &selection_get(&bucket, path, &headers), 404, &missing);
        }
        let anonymous =
            s3_tests::raw_anonymous("GET", &bucket, "key", Some("response-content-type=a"));
        assert_selection_error("anonymous override", &anonymous, 404, &missing);
    });
}

#[test]
fn test_get_authorization_live_policy_denial_uses_selected_action_and_key() {
    s3_tests::run(async {
        let client = CTX.client();
        for versioned in [true, false] {
            let bucket = if versioned {
                setup_versioned_bucket().await
            } else {
                s3_tests::create_bucket_with_ownership(
                    client,
                    aws_sdk_s3::types::ObjectOwnership::ObjectWriter,
                )
                .await
            };
            let key = "dir/a +%<&\u{1}😀";
            let created = put_object(&bucket, key, b"live").await;
            let version = created.version_id().unwrap_or("null");
            let target = "dir/a%20%2B%25%3C%26%01%F0%9F%98%80";
            let get = |query: &str, headers: &[(&str, &str)]| {
                selection_get(&bucket, &format!("{target}{query}"), headers)
            };
            let owner = ("x-amz-expected-bucket-owner", CTX.account_id());
            let wrong = ("x-amz-expected-bucket-owner", CTX.alt_account_id());
            let allowed = get("", &[owner, wrong]);
            let policy = serde_json::json!({
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Deny",
                    "Principal": "*",
                    "Action": ["s3:GetObject", "s3:GetObjectVersion"],
                    "Resource": format!("arn:aws:s3:::{bucket}/*"),
                }]
            });
            client
                .put_bucket_policy()
                .bucket(&bucket)
                .policy(policy.to_string())
                .send_retrying_operation_aborted("deny live reads")
                .await
                .unwrap();
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
            let current = loop {
                let response = get("", &[]);
                if response.status == 403 || tokio::time::Instant::now() >= deadline {
                    break response;
                }
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            };
            let conditional = [("if-match", "\"wrong\""), ("range", "bytes=99-")];
            let explicit = format!("?versionId={version}");
            let denied = [
                ("s3:GetObject", current),
                ("s3:GetObject", get("", &conditional)),
                ("s3:GetObject", get("?partNumber=9", &[])),
                ("s3:GetObjectVersion", get(&explicit, &conditional)),
                (
                    "s3:GetObjectVersion",
                    get(&format!("{explicit}&partNumber=1"), &[]),
                ),
            ];
            let hidden = [
                get("", &[wrong, owner]),
                get(&explicit, &[wrong]),
                get("?partNumber=bad", &[wrong]),
                get("?versionId=bad", &[wrong]),
                s3_tests::raw_anonymous("GET", &bucket, key, None),
            ];
            let malformed = get("?versionId=bad", &[]);
            client
                .delete_bucket_policy()
                .bucket(&bucket)
                .send_retrying_operation_aborted("restore live reads")
                .await
                .unwrap();
            // The control byte in this key cannot be sent in DeleteObjects XML.
            client
                .delete_object()
                .bucket(&bucket)
                .key(key)
                .set_version_id(created.version_id().map(str::to_owned))
                .send_retrying_operation_aborted("delete denied read fixture")
                .await
                .unwrap();
            s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
            assert_eq!(allowed.body, "live");
            for (action, response) in denied {
                let principal =
                    denied_principal(&response, CTX.account_id()).unwrap_or_else(|| {
                        panic!(
                            "missing principal for {action} (versioned={versioned}): {}",
                            response.body
                        )
                    });
                let fields = format!(
                    "<Code>AccessDenied</Code><Message>User: {principal} is not authorized to perform: \
                     {action} on resource: \"arn:aws:s3:::{bucket}/dir/a +%&lt;&amp;&#1;😀\" with an explicit deny in a resource-based policy</Message>"
                );
                assert_selection_error(action, &response, 403, &fields);
            }
            for response in hidden {
                assert_selection_error(
                    "owner mismatch or anonymous",
                    &response,
                    403,
                    GENERIC_DENIAL,
                );
            }
            assert_selection_error(
                "malformed version",
                &malformed,
                400,
                "<Code>InvalidArgument</Code><Message>Invalid version id specified</Message>\
                 <ArgumentName>versionId</ArgumentName><ArgumentValue>bad</ArgumentValue>",
            );
        }
    });
}
