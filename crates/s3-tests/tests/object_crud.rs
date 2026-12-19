// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use aws_lc_rs::{digest, hmac};
use aws_sdk_s3::primitives::ByteStream;
use s3_tests::{
    assert_s3_err_code, delete_all_and_bucket, err_status, raw_object, raw_object_with,
    send_signed_request,
    shape::{
        assert_shape, assert_shape_one_of, error_response_headers, expected_error, shape,
        xml_response_headers,
    },
    unique_bucket, SendRetryingOperationAborted, CTX,
};
use std::time::{SystemTime, UNIX_EPOCH};

/// Create a bucket, returning its name. Tests are responsible for cleanup.
async fn setup_bucket() -> String {
    let client = CTX.client();
    let bucket = unique_bucket();
    s3_tests::create_bucket(client, &bucket).await.unwrap();
    bucket
}

fn agent() -> s3_tests::Agent {
    s3_tests::test_agent()
}

fn sha256_hex(data: &[u8]) -> String {
    let d = digest::digest(&digest::SHA256, data);
    d.as_ref().iter().map(|b| format!("{:02x}", b)).collect()
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> hmac::Tag {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), data)
}

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{:02x}", b)).collect()
}

fn derive_signing_key(secret: &str, date: &str, region: &str, service: &str) -> hmac::Tag {
    let k_secret = format!("AWS4{}", secret);
    let k_date = hmac_sha256(k_secret.as_bytes(), date.as_bytes());
    let k_region = hmac_sha256(k_date.as_ref(), region.as_bytes());
    let k_service = hmac_sha256(k_region.as_ref(), service.as_bytes());
    hmac_sha256(k_service.as_ref(), b"aws4_request")
}

fn days_to_ymd(days: u64) -> (u64, u64, u64) {
    let z = days + 719468;
    let era = z / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m, d)
}

fn host() -> &'static str {
    CTX.endpoint()
        .trim_start_matches("http://")
        .trim_start_matches("https://")
}

struct SignedHeaders {
    authorization: String,
    amz_date: String,
    amz_content_sha256: String,
}

fn signed_put_with_content_encoding(bucket: &str, key: &str, body: &[u8], content_encoding: &str) {
    let path = format!("/{}/{}", bucket, key);
    let body_hash = sha256_hex(body);
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let days = secs / 86400;
    let (year, month, day) = days_to_ymd(days);
    let time_of_day = secs % 86400;
    let hour = time_of_day / 3600;
    let minute = (time_of_day % 3600) / 60;
    let second = time_of_day % 60;
    let date_long = format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        year, month, day, hour, minute, second
    );
    let date_short = &date_long[..8];
    let host_val = host();
    let signed_headers = "host;x-amz-content-sha256;x-amz-date";
    let canonical_headers = format!(
        "host:{}\nx-amz-content-sha256:{}\nx-amz-date:{}\n",
        host_val, body_hash, date_long
    );
    let canonical_request = format!(
        "PUT\n{}\n\n{}\n{}\n{}",
        path, canonical_headers, signed_headers, body_hash
    );
    let canonical_hash = sha256_hex(canonical_request.as_bytes());
    let scope = format!("{}/{}/s3/aws4_request", date_short, CTX.region());
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        date_long, scope, canonical_hash
    );
    let signing_key = derive_signing_key(CTX.secret_key(), date_short, CTX.region(), "s3");
    let signature = hmac_sha256(signing_key.as_ref(), string_to_sign.as_bytes());
    let headers = SignedHeaders {
        authorization: format!(
            "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
            CTX.access_key(),
            scope,
            signed_headers,
            hex_encode(signature.as_ref())
        ),
        amz_date: date_long,
        amz_content_sha256: body_hash,
    };
    let url = format!("{}{}", CTX.endpoint(), path);
    let resp = agent()
        .put(&url)
        .header("Authorization", &headers.authorization)
        .header("x-amz-date", &headers.amz_date)
        .header("x-amz-content-sha256", &headers.amz_content_sha256)
        .header("Content-Encoding", content_encoding)
        .send(body)
        .expect("transport error");
    assert_eq!(
        resp.status().as_u16(),
        200,
        "plain signed PUT with Content-Encoding should succeed"
    );
}

fn response_header(headers: &[(String, String)], name: &str) -> Option<String> {
    headers
        .iter()
        .find(|(header_name, _)| header_name.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.clone())
}

fn signed_put_with_header(
    bucket: &str,
    key: &str,
    body: &[u8],
    header_name: &str,
    header_value: &str,
) {
    let url = format!("{}/{bucket}/{key}", CTX.endpoint());
    let response = send_signed_request(
        "PUT",
        &url,
        body,
        vec![(header_name.to_string(), header_value.to_string())],
    );
    assert_eq!(
        response.status, 200,
        "PUT {header_name} should succeed, got {} body: {}",
        response.status, response.body
    );
}

fn signed_head(bucket: &str, key: &str) -> s3_tests::RawResponse {
    let url = format!("{}/{bucket}/{key}", CTX.endpoint());
    send_signed_request("HEAD", &url, b"", Vec::<(String, String)>::new())
}

// ── PutObject / GetObject basic ──────────────────────────────────────

#[test]
fn test_object_write_file() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let body = b"hello world";

        client
            .put_object()
            .bucket(&bucket)
            .key("testobj")
            .body(ByteStream::from_static(body))
            .send()
            .await
            .unwrap();

        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("testobj")
            .send()
            .await
            .unwrap();
        let data = resp.body.collect().await.unwrap().into_bytes();
        assert_eq!(&data[..], body);

        client
            .delete_object()
            .bucket(&bucket)
            .key("testobj")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

#[test]
fn test_get_object_expected_bucket_owner() {
    s3_tests::run(async {
        let account_id = CTX.account_id().to_string();
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let body = b"hello expected owner";

        client
            .put_object()
            .bucket(&bucket)
            .key("testobj")
            .body(ByteStream::from_static(body))
            .send()
            .await
            .unwrap();

        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("testobj")
            .customize()
            .mutate_request({
                let account_id = account_id.clone();
                move |req| {
                    req.headers_mut()
                        .insert("x-amz-expected-bucket-owner", account_id.clone());
                }
            })
            .send()
            .await
            .unwrap();
        let data = resp.body.collect().await.unwrap().into_bytes();
        assert_eq!(&data[..], body);

        client
            .delete_object()
            .bucket(&bucket)
            .key("testobj")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

#[test]
fn test_get_object_wrong_expected_bucket_owner() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("testobj")
            .body(ByteStream::from_static(b"hello expected owner"))
            .send()
            .await
            .unwrap();

        let result = client
            .get_object()
            .bucket(&bucket)
            .key("testobj")
            .customize()
            .mutate_request(|req| {
                req.headers_mut()
                    .insert("x-amz-expected-bucket-owner", "000000000000");
            })
            .send()
            .await;
        assert_eq!(err_status(&result), 403);
        assert_s3_err_code(&result, "AccessDenied");

        client
            .delete_object()
            .bucket(&bucket)
            .key("testobj")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

#[test]
fn test_object_write_empty() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("empty")
            .body(ByteStream::from_static(b""))
            .send()
            .await
            .unwrap();

        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("empty")
            .send()
            .await
            .unwrap();
        let data = resp.body.collect().await.unwrap().into_bytes();
        assert!(data.is_empty());

        client
            .delete_object()
            .bucket(&bucket)
            .key("empty")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

#[test]
fn test_object_write_overwrite() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("obj")
            .body(ByteStream::from_static(b"first"))
            .send()
            .await
            .unwrap();

        client
            .put_object()
            .bucket(&bucket)
            .key("obj")
            .body(ByteStream::from_static(b"second"))
            .send()
            .await
            .unwrap();

        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("obj")
            .send()
            .await
            .unwrap();
        let data = resp.body.collect().await.unwrap().into_bytes();
        assert_eq!(&data[..], b"second");

        client
            .delete_object()
            .bucket(&bucket)
            .key("obj")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

// ── PutObject returns ETag ───────────────────────────────────────────

#[test]
fn test_object_write_check_etag() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        let resp = client
            .put_object()
            .bucket(&bucket)
            .key("obj")
            .body(ByteStream::from_static(b"data"))
            .send()
            .await
            .unwrap();

        let etag = resp.e_tag().expect("PutObject should return ETag");
        assert!(!etag.is_empty());

        client
            .delete_object()
            .bucket(&bucket)
            .key("obj")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

// ── GetObject nonexistent ────────────────────────────────────────────

#[test]
fn test_object_read_not_exist() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        let response = raw_object("GET", &bucket, "no-such-key");
        assert_shape(
            "GetObject missing key",
            &response,
            &shape()
                .status(404)
                .headers(error_response_headers())
                .body(expected_error::no_such_key("no-such-key")),
        );

        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

#[test]
fn test_put_get_head_object_response_shape() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let key = "shape-object.txt";
        let body = b"response-shape-body";

        let put = raw_object_with(
            "PUT",
            &bucket,
            key,
            body,
            &[
                ("Content-Type", "text/plain"),
                ("Content-Encoding", "gzip"),
                (
                    "Content-Disposition",
                    "attachment; filename=\"shape-object.txt\"",
                ),
                ("Content-Language", "en-US"),
                ("Cache-Control", "max-age=60"),
                ("x-amz-meta-author", "alice"),
            ],
        );
        let put_captures = assert_shape(
            "PutObject shape",
            &put,
            &shape()
                .status(200)
                .headers([
                    ("etag", "{etag}"),
                    ("x-amz-checksum-crc64nvme", "1F3PqQNotl4="),
                    ("x-amz-checksum-type", "FULL_OBJECT"),
                    ("x-amz-server-side-encryption", "AES256"),
                    ("x-amz-request-id", "{request_id}"),
                    ("x-amz-id-2", "{host_id}"),
                ])
                .body_empty(),
        );

        let get_head_headers = [
            ("etag", "{etag}"),
            ("last-modified", "{http_date}"),
            ("accept-ranges", "bytes"),
            ("content-type", "text/plain"),
            ("content-encoding", "gzip"),
            ("cache-control", "max-age=60"),
            (
                "content-disposition",
                "attachment; filename=\"shape-object.txt\"",
            ),
            ("content-language", "en-US"),
            ("x-amz-meta-author", "alice"),
            ("x-amz-server-side-encryption", "AES256"),
            ("content-length", "19"),
            ("x-amz-request-id", "{request_id}"),
            ("x-amz-id-2", "{host_id}"),
        ];

        let get = raw_object("GET", &bucket, key);
        let get_captures = assert_shape(
            "GetObject shape",
            &get,
            &shape()
                .status(200)
                .headers(get_head_headers)
                .body("response-shape-body"),
        );

        let head = raw_object("HEAD", &bucket, key);
        let head_captures = assert_shape(
            "HeadObject shape",
            &head,
            &shape().status(200).headers(get_head_headers).body_empty(),
        );

        assert_eq!(
            put_captures["etag"], get_captures["etag"],
            "GetObject ETag differs from PutObject ETag"
        );
        assert_eq!(
            put_captures["etag"], head_captures["etag"],
            "HeadObject ETag differs from PutObject ETag"
        );

        delete_all_and_bucket(client, &bucket, &[key.to_string()]).await;
    });
}

#[test]
fn test_object_read_rejects_managed_encryption_request_headers() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let key = "managed-encryption-read-request-headers.txt";

        let put = raw_object_with("PUT", &bucket, key, b"encrypted by default", &[]);
        assert_shape(
            "PutObject default managed encryption fixture",
            &put,
            &shape()
                .status(200)
                .headers([
                    ("etag", "{etag}"),
                    ("x-amz-checksum-crc64nvme", "{any}"),
                    ("x-amz-checksum-type", "FULL_OBJECT"),
                    ("x-amz-server-side-encryption", "AES256"),
                    ("x-amz-request-id", "{request_id}"),
                    ("x-amz-id-2", "{host_id}"),
                ])
                .body_empty(),
        );

        let invalid_sse_body = expected_error::invalid_argument_with_value(
            "x-amz-server-side-encryption header is not supported for this operation.",
            "x-amz-server-side-encryption",
            "AES256",
        );
        // Repeated signed GETs against the same object returned both
        // documents during the December 2026 comparison.
        let invalid_kms_key = [
            expected_error::invalid_argument(
                "Server Side Encryption with AWS KMS managed key requires HTTP header x-amz-server-side-encryption : aws:kms",
                "x-amz-server-side-encryption",
            ),
            expected_error::invalid_argument_with_value(
                "x-amz-server-side-encryption-aws-kms-key-id header is not supported for this operation.",
                "x-amz-server-side-encryption-aws-kms-key-id",
                "arn:aws:kms:us-east-1:111122223333:key/example",
            ),
        ].map(|body| shape().status(400).headers(error_response_headers()).body(body));
        let get_with_sse = raw_object_with(
            "GET",
            &bucket,
            key,
            b"",
            &[("x-amz-server-side-encryption", "AES256")],
        );
        assert_shape(
            "GetObject rejects x-amz-server-side-encryption request header",
            &get_with_sse,
            &shape()
                .status(400)
                .headers(error_response_headers())
                .body(invalid_sse_body.as_str()),
        );

        let range_get_with_sse = raw_object_with(
            "GET",
            &bucket,
            key,
            b"",
            &[
                ("Range", "bytes=0-3"),
                ("x-amz-server-side-encryption", "AES256"),
            ],
        );
        assert_shape(
            "GetObject range rejects x-amz-server-side-encryption request header",
            &range_get_with_sse,
            &shape()
                .status(400)
                .headers(error_response_headers())
                .body(invalid_sse_body.as_str()),
        );

        let part_get_with_sse = send_signed_request(
            "GET",
            &format!("{}/{}/{}?partNumber=1", CTX.endpoint(), bucket, key),
            b"",
            [("x-amz-server-side-encryption", "AES256")],
        );
        assert_shape(
            "GetObject partNumber rejects x-amz-server-side-encryption request header",
            &part_get_with_sse,
            &shape()
                .status(400)
                .headers(error_response_headers())
                .body(invalid_sse_body.as_str()),
        );

        let head_with_sse = raw_object_with(
            "HEAD",
            &bucket,
            key,
            b"",
            &[("x-amz-server-side-encryption", "AES256")],
        );
        assert_shape(
            "HeadObject rejects x-amz-server-side-encryption request header",
            &head_with_sse,
            &shape()
                .status(400)
                .headers(error_response_headers())
                .body_empty(),
        );

        let part_head_with_sse = send_signed_request(
            "HEAD",
            &format!("{}/{}/{}?partNumber=1", CTX.endpoint(), bucket, key),
            b"",
            [("x-amz-server-side-encryption", "AES256")],
        );
        assert_shape(
            "HeadObject partNumber rejects x-amz-server-side-encryption request header",
            &part_head_with_sse,
            &shape()
                .status(400)
                .headers(error_response_headers())
                .body_empty(),
        );

        let get_with_kms_key = raw_object_with(
            "GET",
            &bucket,
            key,
            b"",
            &[(
                "x-amz-server-side-encryption-aws-kms-key-id",
                "arn:aws:kms:us-east-1:111122223333:key/example",
            )],
        );
        assert_shape_one_of(
            "GetObject rejects x-amz-server-side-encryption-aws-kms-key-id request header",
            &get_with_kms_key,
            &invalid_kms_key,
        );

        let range_get_with_kms_key = raw_object_with(
            "GET",
            &bucket,
            key,
            b"",
            &[
                ("Range", "bytes=0-3"),
                (
                    "x-amz-server-side-encryption-aws-kms-key-id",
                    "arn:aws:kms:us-east-1:111122223333:key/example",
                ),
            ],
        );
        assert_shape_one_of(
            "GetObject range rejects x-amz-server-side-encryption-aws-kms-key-id request header",
            &range_get_with_kms_key,
            &invalid_kms_key,
        );

        let part_get_with_kms_key = send_signed_request(
            "GET",
            &format!("{}/{}/{}?partNumber=1", CTX.endpoint(), bucket, key),
            b"",
            [(
                "x-amz-server-side-encryption-aws-kms-key-id",
                "arn:aws:kms:us-east-1:111122223333:key/example",
            )],
        );
        assert_shape_one_of(
            "GetObject partNumber rejects x-amz-server-side-encryption-aws-kms-key-id request header",
            &part_get_with_kms_key,
            &invalid_kms_key,
        );

        let head_with_kms_key = raw_object_with(
            "HEAD",
            &bucket,
            key,
            b"",
            &[(
                "x-amz-server-side-encryption-aws-kms-key-id",
                "arn:aws:kms:us-east-1:111122223333:key/example",
            )],
        );
        assert_shape(
            "HeadObject rejects x-amz-server-side-encryption-aws-kms-key-id request header",
            &head_with_kms_key,
            &shape()
                .status(400)
                .headers(error_response_headers())
                .body_empty(),
        );

        let part_head_with_kms_key = send_signed_request(
            "HEAD",
            &format!("{}/{}/{}?partNumber=1", CTX.endpoint(), bucket, key),
            b"",
            [(
                "x-amz-server-side-encryption-aws-kms-key-id",
                "arn:aws:kms:us-east-1:111122223333:key/example",
            )],
        );
        assert_shape(
            "HeadObject partNumber rejects x-amz-server-side-encryption-aws-kms-key-id request header",
            &part_head_with_kms_key,
            &shape()
                .status(400)
                .headers(error_response_headers())
                .body_empty(),
        );

        delete_all_and_bucket(client, &bucket, &[key.to_string()]).await;
    });
}

#[test]
fn test_object_read_nonexistent_bucket() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = unique_bucket();
        let result = client
            .get_object()
            .bucket(&bucket)
            .key("key")
            .send_retrying_operation_aborted("get object from nonexistent bucket")
            .await;
        assert!(result.is_err());
    });
}

// ── HeadObject ───────────────────────────────────────────────────────

#[test]
fn test_object_head_existing() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let body = b"head test content";

        client
            .put_object()
            .bucket(&bucket)
            .key("obj")
            .body(ByteStream::from_static(body))
            .send()
            .await
            .unwrap();

        let resp = client
            .head_object()
            .bucket(&bucket)
            .key("obj")
            .send()
            .await
            .unwrap();

        assert_eq!(resp.content_length(), Some(body.len() as i64));
        assert!(resp.e_tag().is_some());

        client
            .delete_object()
            .bucket(&bucket)
            .key("obj")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

#[test]
fn test_object_head_nonexistent() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        let result = client
            .head_object()
            .bucket(&bucket)
            .key("no-such-key")
            .send()
            .await;
        assert!(result.is_err());

        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

// ── DeleteObject ─────────────────────────────────────────────────────

#[test]
fn test_object_delete_existing() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("todelete")
            .body(ByteStream::from_static(b"bye"))
            .send()
            .await
            .unwrap();

        client
            .delete_object()
            .bucket(&bucket)
            .key("todelete")
            .send()
            .await
            .unwrap();

        // Verify it's gone
        let result = client
            .get_object()
            .bucket(&bucket)
            .key("todelete")
            .send()
            .await;
        assert!(result.is_err());

        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

#[test]
fn test_object_delete_nonexistent() {
    s3_tests::run(async {
        // S3 returns 204 for deleting nonexistent objects (idempotent)
        let client = CTX.client();
        let bucket = setup_bucket().await;

        client
            .delete_object()
            .bucket(&bucket)
            .key("nonexistent")
            .send()
            .await
            .unwrap();

        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

// ── Content-Type ─────────────────────────────────────────────────────

#[test]
fn test_object_content_type() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("typed")
            .content_type("text/html")
            .body(ByteStream::from_static(b"<h1>hi</h1>"))
            .send()
            .await
            .unwrap();

        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("typed")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.content_type(), Some("text/html"));

        client
            .delete_object()
            .bucket(&bucket)
            .key("typed")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

#[test]
fn test_object_default_content_type() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("noct")
            .body(ByteStream::from_static(b"binary"))
            .send()
            .await
            .unwrap();

        let resp = client
            .head_object()
            .bucket(&bucket)
            .key("noct")
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.content_type(),
            Some("application/octet-stream"),
            "unexpected content-type"
        );

        client
            .delete_object()
            .bucket(&bucket)
            .key("noct")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

// ── User Metadata (x-amz-meta-*) ────────────────────────────────────

#[test]
fn test_object_metadata_round_trip() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("meta")
            .metadata("color", "blue")
            .metadata("size", "42")
            .body(ByteStream::from_static(b"data"))
            .send()
            .await
            .unwrap();

        let resp = client
            .head_object()
            .bucket(&bucket)
            .key("meta")
            .send()
            .await
            .unwrap();

        let metadata = resp.metadata().unwrap();
        assert_eq!(metadata.get("color").map(|s| s.as_str()), Some("blue"));
        assert_eq!(metadata.get("size").map(|s| s.as_str()), Some("42"));

        client
            .delete_object()
            .bucket(&bucket)
            .key("meta")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

#[test]
fn test_object_metadata_in_get() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("meta2")
            .metadata("tag", "value")
            .body(ByteStream::from_static(b"data"))
            .send()
            .await
            .unwrap();

        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("meta2")
            .send()
            .await
            .unwrap();

        let metadata = resp.metadata().unwrap();
        assert_eq!(metadata.get("tag").map(|s| s.as_str()), Some("value"));

        client
            .delete_object()
            .bucket(&bucket)
            .key("meta2")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

/// Empty metadata value should be stored and retrieved as empty string.
#[test]
fn test_object_metadata_empty_value() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("meta-empty")
            .metadata("meta1", "")
            .body(ByteStream::from_static(b"bar"))
            .send()
            .await
            .unwrap();

        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("meta-empty")
            .send()
            .await
            .unwrap();

        let metadata = resp.metadata().unwrap();
        assert_eq!(metadata.get("meta1").map(|s| s.as_str()), Some(""));

        client
            .delete_object()
            .bucket(&bucket)
            .key("meta-empty")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

/// Overwriting metadata with empty value replaces the old value.
#[test]
fn test_object_metadata_overwrite_to_empty() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        // First put with a non-empty metadata value
        client
            .put_object()
            .bucket(&bucket)
            .key("foo")
            .metadata("meta1", "oldmeta")
            .body(ByteStream::from_static(b"bar"))
            .send()
            .await
            .unwrap();

        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("foo")
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.metadata().unwrap().get("meta1").map(|s| s.as_str()),
            Some("oldmeta")
        );

        // Overwrite with empty metadata value
        client
            .put_object()
            .bucket(&bucket)
            .key("foo")
            .metadata("meta1", "")
            .body(ByteStream::from_static(b"bar"))
            .send()
            .await
            .unwrap();

        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("foo")
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.metadata().unwrap().get("meta1").map(|s| s.as_str()),
            Some("")
        );

        client
            .delete_object()
            .bucket(&bucket)
            .key("foo")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

/// Re-putting an object without metadata clears all previous metadata.
#[test]
fn test_object_metadata_replaced_on_put() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        // Put with metadata
        client
            .put_object()
            .bucket(&bucket)
            .key("foo")
            .metadata("meta1", "bar")
            .body(ByteStream::from_static(b"bar"))
            .send()
            .await
            .unwrap();

        // Re-put same key without any metadata
        client
            .put_object()
            .bucket(&bucket)
            .key("foo")
            .body(ByteStream::from_static(b"bar"))
            .send()
            .await
            .unwrap();

        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("foo")
            .send()
            .await
            .unwrap();

        // Metadata should be empty (or None)
        let metadata = resp.metadata();
        let is_empty = metadata.is_none() || metadata.unwrap().is_empty();
        assert!(
            is_empty,
            "metadata should be cleared on re-put without metadata"
        );

        client
            .delete_object()
            .bucket(&bucket)
            .key("foo")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

/// AWS accepts non-ASCII (unicode) metadata values.
#[test]
fn test_object_metadata_unicode_accepted() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        let unicode_value = "Hello World\u{e9}"; // "Hello Worldé"
        client
            .put_object()
            .bucket(&bucket)
            .key("unicode-meta")
            .metadata("meta1", unicode_value)
            .body(ByteStream::from_static(b"bar"))
            .send()
            .await
            .unwrap();

        // Verify round-trip: both AWS and our server RFC 2047 encode
        // non-ASCII metadata values in response headers.
        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("unicode-meta")
            .send()
            .await
            .unwrap();
        let meta = resp.metadata().unwrap();
        let returned = meta.get("meta1").unwrap();
        assert_eq!(
            returned, "=?UTF-8?Q?Hello_World=C3=83=C2=A9?=",
            "expected RFC 2047 Q-encoded value, got: {}",
            returned
        );

        client
            .delete_object()
            .bucket(&bucket)
            .key("unicode-meta")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

#[test]
fn test_object_metadata_too_large() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let oversized = "m".repeat(3000);

        // 3000 bytes of value plus "mint-test" (the x-amz-meta- prefix does
        // not count towards the metadata size limit).
        let response = raw_object_with(
            "PUT",
            &bucket,
            "metadata-too-large",
            b"",
            &[("x-amz-meta-mint-test", oversized.as_str())],
        );
        assert_shape_one_of(
            "PutObject user metadata too large",
            &response,
            &expected_error::metadata_too_large_alternatives(3009, 2048).map(|body| {
                shape()
                    .status(400)
                    .headers(error_response_headers())
                    .body(body)
            }),
        );

        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

#[test]
fn test_object_system_metadata_too_large() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let oversized = "d".repeat(3000);

        // 3000 bytes of value plus "content-disposition" counts as 3019.
        let response = raw_object_with(
            "PUT",
            &bucket,
            "system-metadata-too-large",
            b"",
            &[("Content-Disposition", oversized.as_str())],
        );
        assert_shape_one_of(
            "PutObject system metadata too large",
            &response,
            &expected_error::metadata_too_large_alternatives(3019, 2048).map(|body| {
                shape()
                    .status(400)
                    .headers(error_response_headers())
                    .body(body)
            }),
        );

        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

#[test]
fn test_put_object_rejects_request_header_section_over_limit() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let padding = "p".repeat(9000);
        let response = raw_object_with(
            "PUT",
            &bucket,
            "header-section-too-large",
            b"",
            &[("x-test-padding", padding.as_str())],
        );
        assert_shape(
            "PutObject header section too large",
            &response,
            &shape()
                .status(400)
                .headers(error_response_headers())
                .body(expected_error::request_header_section_too_large(8192)),
        );

        let keys: Vec<String> = Vec::new();
        delete_all_and_bucket(client, &bucket, &keys).await;
    });
}

// ── ETag consistency ─────────────────────────────────────────────────

#[test]
fn test_object_etag_matches_head_and_get() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        let put_resp = client
            .put_object()
            .bucket(&bucket)
            .key("etag")
            .body(ByteStream::from_static(b"etag test"))
            .send()
            .await
            .unwrap();
        let put_etag = put_resp.e_tag().unwrap().to_string();

        let head_resp = client
            .head_object()
            .bucket(&bucket)
            .key("etag")
            .send()
            .await
            .unwrap();
        let head_etag = head_resp.e_tag().unwrap().to_string();

        let get_resp = client
            .get_object()
            .bucket(&bucket)
            .key("etag")
            .send()
            .await
            .unwrap();
        let get_etag = get_resp.e_tag().unwrap().to_string();

        assert_eq!(put_etag, head_etag);
        assert_eq!(put_etag, get_etag);

        client
            .delete_object()
            .bucket(&bucket)
            .key("etag")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

// ── Same content produces same ETag ──────────────────────────────────

#[test]
fn test_object_same_content_same_etag() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let body = b"deterministic content";

        let resp1 = client
            .put_object()
            .bucket(&bucket)
            .key("obj1")
            .body(ByteStream::from_static(body))
            .send()
            .await
            .unwrap();

        let resp2 = client
            .put_object()
            .bucket(&bucket)
            .key("obj2")
            .body(ByteStream::from_static(body))
            .send()
            .await
            .unwrap();

        assert_eq!(resp1.e_tag(), resp2.e_tag());

        client
            .delete_object()
            .bucket(&bucket)
            .key("obj1")
            .send()
            .await
            .unwrap();
        client
            .delete_object()
            .bucket(&bucket)
            .key("obj2")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

// ── Special key names ────────────────────────────────────────────────

#[test]
fn test_object_key_with_slashes() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("a/b/c/d")
            .body(ByteStream::from_static(b"nested"))
            .send()
            .await
            .unwrap();

        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("a/b/c/d")
            .send()
            .await
            .unwrap();
        let data = resp.body.collect().await.unwrap().into_bytes();
        assert_eq!(&data[..], b"nested");

        client
            .delete_object()
            .bucket(&bucket)
            .key("a/b/c/d")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

#[test]
fn test_object_key_with_spaces() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("hello world")
            .body(ByteStream::from_static(b"spaces"))
            .send()
            .await
            .unwrap();

        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("hello world")
            .send()
            .await
            .unwrap();
        let data = resp.body.collect().await.unwrap().into_bytes();
        assert_eq!(&data[..], b"spaces");

        client
            .delete_object()
            .bucket(&bucket)
            .key("hello world")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

// ── Cache-Control ────────────────────────────────────────────────────

#[test]
fn test_object_write_cache_control() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("cached")
            .cache_control("max-age=3600")
            .body(ByteStream::from_static(b"data"))
            .send()
            .await
            .unwrap();

        let resp = client
            .head_object()
            .bucket(&bucket)
            .key("cached")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.cache_control(), Some("max-age=3600"));

        client
            .delete_object()
            .bucket(&bucket)
            .key("cached")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

#[test]
fn test_object_system_metadata_headers_round_trip_raw_values() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let cases = [
            ("Cache-Control", "max-age=60,private"),
            ("Content-Disposition", "attachment;filename=\"report.pdf\""),
            ("Content-Encoding", "gzip,br"),
            ("Content-Language", "en-US,fr-CA"),
            ("Content-Type", "text/plain;charset=utf-8"),
            ("Expires", "Mon, 15 Jan 2024 12:30:45 GMT"),
        ];
        let mut keys = Vec::with_capacity(cases.len());

        for (index, (header_name, header_value)) in cases.iter().enumerate() {
            let key = format!("raw-header-roundtrip-{index}");
            signed_put_with_header(&bucket, &key, b"data", header_name, header_value);

            let response = signed_head(&bucket, &key);
            assert_eq!(
                response.status, 200,
                "HEAD for {header_name} should succeed, got body: {}",
                response.body
            );
            assert_eq!(
                response_header(&response.headers, header_name),
                Some((*header_value).to_string()),
                "expected {header_name} to round-trip exactly"
            );

            keys.push(key);
        }

        delete_all_and_bucket(client, &bucket, &keys).await;
    });
}

// ── Content-Disposition ──────────────────────────────────────────────

#[test]
fn test_object_content_disposition() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("file")
            .content_disposition("attachment; filename=\"report.pdf\"")
            .body(ByteStream::from_static(b"data"))
            .send()
            .await
            .unwrap();

        let resp = client
            .head_object()
            .bucket(&bucket)
            .key("file")
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.content_disposition(),
            Some("attachment; filename=\"report.pdf\"")
        );

        client
            .delete_object()
            .bucket(&bucket)
            .key("file")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

// ── Content-Encoding ─────────────────────────────────────────────────

#[test]
fn test_object_content_encoding() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("gzipped")
            .content_encoding("gzip")
            .body(ByteStream::from_static(b"compressed"))
            .send()
            .await
            .unwrap();

        let resp = client
            .head_object()
            .bucket(&bucket)
            .key("gzipped")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.content_encoding(), Some("gzip"));

        client
            .delete_object()
            .bucket(&bucket)
            .key("gzipped")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

// ── Content-Language ─────────────────────────────────────────────────

#[test]
fn test_object_content_language() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("french")
            .content_language("fr")
            .body(ByteStream::from_static(b"bonjour"))
            .send()
            .await
            .unwrap();

        let resp = client
            .head_object()
            .bucket(&bucket)
            .key("french")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.content_language(), Some("fr"));

        client
            .delete_object()
            .bucket(&bucket)
            .key("french")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

// ── HEAD zero-byte object ───────────────────────────────────────────

#[test]
fn test_object_head_zero_bytes() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("empty")
            .body(ByteStream::from_static(b""))
            .send()
            .await
            .unwrap();

        let resp = client
            .head_object()
            .bucket(&bucket)
            .key("empty")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.content_length(), Some(0));
        assert!(resp.e_tag().is_some());

        client
            .delete_object()
            .bucket(&bucket)
            .key("empty")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

// ── Read with unreadable key ────────────────────────────────────────

#[test]
fn test_object_read_unreadable() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let key = "\u{2680}";

        client
            .put_object()
            .bucket(&bucket)
            .key(key)
            .body(ByteStream::from_static(b"data"))
            .send()
            .await
            .unwrap();

        let resp = client
            .get_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
        let data = resp.body.collect().await.unwrap().into_bytes();
        assert_eq!(&data[..], b"data");

        client
            .delete_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

// ── Expires header ──────────────────────────────────────────────────

#[test]
fn test_object_write_expires() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        let expires = aws_sdk_s3::primitives::DateTime::from_secs(4_102_444_800); // 2100-01-01
        client
            .put_object()
            .bucket(&bucket)
            .key("obj")
            .expires(expires)
            .body(ByteStream::from_static(b"data"))
            .send()
            .await
            .unwrap();

        let resp = client
            .head_object()
            .bucket(&bucket)
            .key("obj")
            .send()
            .await
            .unwrap();
        assert!(resp.expires_string().is_some());

        client
            .delete_object()
            .bucket(&bucket)
            .key("obj")
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

// ── Full lifecycle: write → read → update → read → delete ──────────

#[test]
fn test_object_write_read_update_read_delete() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        // Write
        client
            .put_object()
            .bucket(&bucket)
            .key("obj")
            .body(ByteStream::from_static(b"v1"))
            .send()
            .await
            .unwrap();

        // Read
        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("obj")
            .send()
            .await
            .unwrap();
        let data = resp.body.collect().await.unwrap().into_bytes();
        assert_eq!(&data[..], b"v1");

        // Update
        client
            .put_object()
            .bucket(&bucket)
            .key("obj")
            .body(ByteStream::from_static(b"v2"))
            .send()
            .await
            .unwrap();

        // Read again
        let resp = client
            .get_object()
            .bucket(&bucket)
            .key("obj")
            .send()
            .await
            .unwrap();
        let data = resp.body.collect().await.unwrap().into_bytes();
        assert_eq!(&data[..], b"v2");

        // Delete
        client
            .delete_object()
            .bucket(&bucket)
            .key("obj")
            .send_retrying_operation_aborted("delete object CRUD object")
            .await
            .unwrap();

        // Verify gone
        let result = client
            .get_object()
            .bucket(&bucket)
            .key("obj")
            .send_retrying_operation_aborted("get object after delete")
            .await;
        assert!(result.is_err());

        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

// ── Write to nonexistent bucket ─────────────────────────────────────

#[test]
fn test_object_write_to_nonexist_bucket() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = unique_bucket();

        let result = client
            .put_object()
            .bucket(&bucket)
            .key("key")
            .body(ByteStream::from_static(b"data"))
            .send()
            .await;
        assert_eq!(err_status(&result), 404);
    });
}

// ── Content-Encoding aws-chunked stripping ──────────────────────────

/// Port of Ceph test_object_content_encoding_aws_chunked.
/// Plain user-supplied Content-Encoding values are stored verbatim; the
/// transport-only aws-chunked token is stripped only for actual aws-chunked
/// streaming uploads.
#[test]
fn test_object_content_encoding_aws_chunked() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let key = "ce-test";

        // 1. gzip only — returned as-is
        client
            .put_object()
            .bucket(&bucket)
            .key(key)
            .content_encoding("gzip")
            .body(ByteStream::from_static(b"data"))
            .send()
            .await
            .unwrap();
        let resp = client
            .head_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.content_encoding(), Some("gzip"));

        // 2. deflate, gzip — returned as-is
        client
            .put_object()
            .bucket(&bucket)
            .key(key)
            .content_encoding("deflate, gzip")
            .body(ByteStream::from_static(b"data"))
            .send()
            .await
            .unwrap();
        let resp = client
            .head_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.content_encoding(), Some("deflate, gzip"));

        // 3. gzip, aws-chunked — stored as-is for a plain non-streaming PUT.
        signed_put_with_content_encoding(&bucket, key, b"data", "gzip, aws-chunked");
        let resp = client
            .head_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.content_encoding(), Some("gzip, aws-chunked"));

        // 4. aws-chunked, gzip — stored as-is for a plain non-streaming PUT.
        signed_put_with_content_encoding(&bucket, key, b"data", "aws-chunked, gzip");
        let resp = client
            .head_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.content_encoding(), Some("aws-chunked, gzip"));

        // 5. aws-chunked only — stored as-is for a plain non-streaming PUT.
        signed_put_with_content_encoding(&bucket, key, b"data", "aws-chunked");
        let resp = client
            .head_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.content_encoding(), Some("aws-chunked"));

        // Cleanup
        client
            .delete_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

#[test]
fn test_get_object_acl_response_shape() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let key = "shape-object-acl.txt";
        s3_tests::put_object_retrying_operation_aborted(
            client,
            &bucket,
            key,
            b"object-acl".to_vec(),
        )
        .await;

        let response = s3_tests::raw_object_query("GET", &bucket, key, "acl=");
        assert_shape(
            "GetObjectAcl shape",
            &response,
            &shape().status(200).headers(xml_response_headers()).body(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<AccessControlPolicy \
                     xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Owner><ID>{owner_id}</ID>\
                     </Owner><AccessControlList><Grant><Grantee \
                     xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" \
                     xsi:type=\"CanonicalUser\"><ID>{owner_id}</ID></Grantee>\
                     <Permission>FULL_CONTROL</Permission></Grant></AccessControlList>\
                     </AccessControlPolicy>",
            ),
        );

        s3_tests::delete_object_retrying_operation_aborted(client, &bucket, key)
            .await
            .expect("delete object acl shape fixture");
        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

/// Full error shape for a PUT whose key exceeds 1024 bytes: direct object
/// requests get the declaration-carrying `KeyTooLongError` body (the
/// DeleteObjects variant omits the declaration; both AWS probed).
#[test]
fn test_put_object_key_too_long_error_shape() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let long_key = "k".repeat(1025);

        let response = raw_object_with("PUT", &bucket, &long_key, b"x", &[]);
        assert_shape(
            "PutObject key too long",
            &response,
            &shape()
                .status(400)
                .headers(error_response_headers())
                .body(expected_error::key_too_long(1025, 1024)),
        );

        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

#[test]
fn test_put_metadata_storage_class_and_redirect_documents() {
    s3_tests::run(async {
        const CLASS: &str = "x-amz-storage-class";
        const REDIRECT: &str = "x-amz-website-redirect-location";
        let bucket = setup_bucket().await;
        let put =
            |headers: &[(&str, &str)]| raw_object_with("PUT", &bucket, "key", b"data", headers);
        let error = |code: &str, message: &str, fields: &str| {
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code>\
                 <Message>{message}</Message>{fields}<RequestId>{{request_id}}</RequestId>\
                 <HostId>{{host_id}}</HostId></Error>"
            )
        };
        let duplicate_redirect = |value: &str| {
            error(
                "InvalidArgument",
                "Only one header for website redirect location may be specified.",
                &format!(
                    "<ArgumentName>{REDIRECT}</ArgumentName><ArgumentValue>{value}</ArgumentValue>"
                ),
            )
        };
        let invalid = |value: &str| {
            error(
                "InvalidStorageClass",
                "The storage class you specified is not valid",
                &format!("<StorageClassRequested>{value}</StorageClassRequested>"),
            )
        };
        let tag = ("x-amz-tagging", "a=%23");
        let bad = (CLASS, "bad");
        let md5 = ("content-md5", "bad");
        let redirect = (REDIRECT, "bad");
        let empty_redirect = error(
            "InvalidRedirectLocation",
            "The website redirect location must be non-empty.",
            "",
        );
        let unsupported_trailer = error(
            "InvalidRequest",
            "The value specified in the x-amz-trailer header is not supported",
            "",
        );
        let mut cases = vec![
            ("invalid class", put(&[bad]), invalid("bad")),
            (
                "case sensitive",
                put(&[(CLASS, "standard")]),
                invalid("standard"),
            ),
            ("empty class", put(&[(CLASS, "")]), invalid("")),
            (
                "escaped class",
                put(&[(CLASS, "S&<\""), tag]),
                invalid("S&amp;&lt;\""),
            ),
            (
                "class before duplicate tags",
                put(&[bad, ("x-amz-tagging", "a&a")]),
                invalid("bad"),
            ),
            ("class before MD5", put(&[bad, md5]), invalid("bad")),
            (
                "class before CRC32",
                put(&[bad, ("x-amz-checksum-crc32", "bad")]),
                invalid("bad"),
            ),
            (
                "duplicate class",
                put(&[(CLASS, "STANDARD"), (CLASS, "STANDARD")]),
                invalid("STANDARD"),
            ),
            (
                "second class",
                put(&[bad, (CLASS, "two"), (CLASS, "three")]),
                invalid("two"),
            ),
            (
                "empty redirect",
                put(&[(REDIRECT, ""), tag]),
                empty_redirect,
            ),
            (
                "duplicate redirect before condition",
                put(&[(REDIRECT, "/a"), (REDIRECT, "/b"), ("if-match", "*")]),
                duplicate_redirect("/b"),
            ),
            (
                "duplicate redirect echoes second value",
                put(&[(REDIRECT, "/ok"), (REDIRECT, "/\""), md5]),
                duplicate_redirect("/\""),
            ),
            (
                "unsupported trailer before class",
                put(&[bad, ("x-amz-trailer", "bad")]),
                unsupported_trailer,
            ),
        ];
        for competing in [bad, md5, ("x-amz-checksum-crc32", "bad")] {
            let expected = error(
                "InvalidRedirectLocation",
                "The website redirect location must have a prefix of 'http://' or 'https://' or '/'.",
                "",
            );
            cases.push((competing.0, put(&[competing, redirect]), expected));
        }
        for class in ["OUTPOSTS", "SNOW", "EXPRESS_ONEZONE"] {
            cases.push((class, put(&[(CLASS, class), tag]), invalid(class)));
        }
        for class in ["FSX_OPENZFS", "FSX_ONTAP"] {
            let expected = error(
                "InvalidArgument",
                &format!("{class} is not allowed."),
                &format!(
                    "<ArgumentName>{CLASS}</ArgumentName><ArgumentValue>{class}</ArgumentValue>"
                ),
            );
            cases.push((class, put(&[(CLASS, class), tag]), expected));
        }
        for class in [
            "STANDARD",
            "REDUCED_REDUNDANCY",
            "STANDARD_IA",
            "ONEZONE_IA",
            "INTELLIGENT_TIERING",
            "GLACIER",
            "GLACIER_IR",
            "DEEP_ARCHIVE",
        ] {
            cases.push((
                class,
                put(&[(CLASS, class), tag]),
                error(
                    "InvalidTag",
                    "The TagValue you have provided is invalid",
                    "<TagKey>a</TagKey><TagValue>#</TagValue>",
                ),
            ));
        }
        let head = raw_object("HEAD", &bucket, "key");
        delete_all_and_bucket(CTX.client(), &bucket, &["key".to_owned()]).await;
        for (label, response, body) in cases {
            assert_shape(
                label,
                &response,
                &shape()
                    .status(400)
                    .headers(error_response_headers())
                    .body(body),
            );
        }
        assert_eq!(head.status, 404);
    });
}

#[test]
fn test_put_metadata_complete_sizes_and_precedence() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let large = "x".repeat(2100);
        let user = ("x-amz-meta-u", large.as_str());
        let system = ("content-disposition", large.as_str());
        let owner = ("x-amz-expected-bucket-owner", "999999999999");
        let invalid = ("x-amz-storage-class", "bad");
        let redirect = ("x-amz-website-redirect-location", "bad");
        let put =
            |headers: &[(&str, &str)]| raw_object_with("PUT", &bucket, "key", b"data", headers);
        let cases = [
            ("owner", put(&[user, owner]), 2101),
            (
                "system before condition",
                put(&[system, ("if-match", "*")]),
                2119,
            ),
            ("class", put(&[invalid, user]), 2101),
            ("system first", put(&[system, user]), 2101),
            ("user first", put(&[user, system]), 2101),
            ("user total", put(&[user, ("x-amz-meta-foo", "bar")]), 2107),
            ("duplicate user fields", put(&[user, user]), 4202),
            (
                "single prefix",
                put(&[("x-amz-meta-x-amz-meta-k", &large)]),
                2112,
            ),
            (
                "system total",
                put(&[system, ("content-type", "example/type")]),
                2143,
            ),
            ("redirect included", put(&[redirect, system]), 2153),
            (
                "redirect before prefix validation",
                put(&[("x-amz-website-redirect-location", &large)]),
                2131,
            ),
        ];
        let padding = "p".repeat(9000);
        let too_large = put(&[("x-test-padding", &padding), user, owner]);
        let head = raw_object("HEAD", &bucket, "key");
        delete_all_and_bucket(CTX.client(), &bucket, &["key".to_owned()]).await;
        for (label, response, size) in cases {
            assert_shape_one_of(
                label,
                &response,
                &expected_error::metadata_too_large_alternatives(size, 2048).map(|body| {
                    shape()
                        .status(400)
                        .headers(error_response_headers())
                        .body(body)
                }),
            );
        }
        assert_shape(
            "section before metadata and owner",
            &too_large,
            &shape()
                .status(400)
                .headers(error_response_headers())
                .body(expected_error::request_header_section_too_large(8192)),
        );
        assert_eq!(head.status, 404);
    });
}

#[test]
fn test_put_metadata_unicode_limit_preserves_object() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let client = CTX.client();
        let key = "metadata-unicode";
        let mut results = Vec::new();
        for n in [511, 512, 513, 1023] {
            let result = client
                .put_object()
                .bucket(&bucket)
                .key(key)
                .metadata("m", "é".repeat(n))
                .body(ByteStream::from(n.to_string().into_bytes()))
                .send()
                .await;
            results.push((n, result));
        }
        let read = raw_object("GET", &bucket, key);
        delete_all_and_bucket(client, &bucket, &[key.to_owned()]).await;
        for (n, result) in results {
            if n == 511 {
                result.unwrap();
                continue;
            }
            assert_s3_err_code(&result, "MetadataTooLarge");
            let err = result.unwrap_err();
            let raw = err.raw_response().unwrap();
            assert_eq!(raw.status().as_u16(), 400);
            let xml = std::str::from_utf8(raw.body().bytes().unwrap()).unwrap();
            assert!(
                xml.contains(&format!("<Size>{}</Size>", 1 + 4 * n)),
                "{xml}"
            );
        }
        assert_eq!(read.status, 200);
        assert_eq!(read.body, "511");
    });
}

#[test]
fn test_put_metadata_repeated_fields_and_encoded_words() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let key = "metadata-readback";
        let first = [
            ("Content-Type", "text/plain"),
            ("Content-Encoding", "identity"),
            ("Content-Disposition", "inline"),
            ("Content-Language", "en"),
            ("Cache-Control", "private"),
            ("Expires", "Mon, 15 Jan 2024 12:30:45 GMT"),
        ];
        let mut fields = first.to_vec();
        fields.extend([
            ("content-type", "text/html"),
            ("content-encoding", "gzip"),
            ("content-disposition", "attachment"),
            ("content-language", "de"),
            ("cache-control", "no-cache"),
            ("expires", "Tue, 16 Jan 2024 12:30:45 GMT"),
            ("x-amz-meta-a", "first"),
            ("X-Amz-Meta-A", "second"),
            ("x-amz-meta-", "yes"),
            ("x-amz-meta-encoded", "=?UTF-8?Q?hello_world?="),
            ("x-amz-meta-encoded", "=?UTF-8?B?aGVsbG8gd29ybGQ=?="),
            ("x-amz-meta-adjacent", "=?utf-8?Q?one?= =?utf-8?B?dHdv?="),
            ("x-amz-meta-latin", "=?ISO-8859-1?Q?caf=E9?="),
            ("x-amz-meta-euro", "=?UTF-8?Q?=E2=82=AC?="),
            ("x-amz-meta-malformed", "=?UTF-8?Q?abc=GG?="),
            ("x-amz-meta-safe", "=?UTF-8?Q?a=0D=0Ab?="),
        ]);
        let put = raw_object_with("PUT", &bucket, key, b"data", &fields);
        let head = raw_object("HEAD", &bucket, key);
        let get = raw_object("GET", &bucket, key);
        let bad = raw_object_with(
            "PUT",
            &bucket,
            key,
            b"replacement",
            &[
                ("x-amz-meta-unknown", "=?BAD?Q?hello?="),
                ("x-amz-storage-class", "bad"),
            ],
        );
        delete_all_and_bucket(CTX.client(), &bucket, &[key.to_owned()]).await;
        assert_eq!(put.status, 200, "{}", put.body);
        for response in [head, get] {
            assert_eq!(response.status, 200);
            assert_eq!(response_header(&response.headers, "x-amz-meta-"), None);
            for (name, expected) in first.into_iter().chain([
                ("x-amz-missing-meta", "1"),
                ("x-amz-meta-a", "first,second"),
                ("x-amz-meta-encoded", "hello world,hello world"),
                ("x-amz-meta-adjacent", "onetwo"),
                ("x-amz-meta-latin", "=?UTF-8?Q?caf=C3=A9?="),
                ("x-amz-meta-euro", "=?UTF-8?B?4oKs?="),
                ("x-amz-meta-malformed", "=?UTF-8?Q?abc=GG?="),
                ("x-amz-meta-safe", "a  b"),
            ]) {
                assert_eq!(
                    response_header(&response.headers, name).as_deref(),
                    Some(expected),
                    "{name}"
                );
            }
        }
        assert_shape("invalid metadata before storage class", &bad,
            &shape().status(400).headers(error_response_headers()).body(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InvalidArgument</Code>\
                 <Message>Invalid header value.</Message><ArgumentName>x-amz-meta-unknown</ArgumentName>\
                 <ArgumentValue>=?BAD?Q?hello?=</ArgumentValue><RequestId>{request_id}</RequestId>\
                 <HostId>{host_id}</HostId></Error>"));
    });
}

#[test]
fn test_put_metadata_signed_header_section_boundaries() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let keys = ["key".to_owned(), "k".repeat(201)];
        let mut cases = Vec::new();
        for (key, names) in [
            (&keys[0], vec!["x-pad"]),
            (&keys[0], vec!["x-longer-padding-name", "x-other"]),
            (&keys[1], vec!["x-pad"; 6]),
        ] {
            let url = format!("{}/{bucket}/{key}", CTX.endpoint());
            let signed = s3_tests::sign_request_headers_with_credentials(
                "PUT",
                &url,
                b"ok",
                names.iter().map(|name| (*name, "")),
                s3_tests::SignedRequestCredentials {
                    access_key: CTX.access_key(),
                    secret_key: CTX.secret_key(),
                    region: CTX.region(),
                    tls_ca_pem: CTX.tls_ca_pem(),
                },
            );
            // Measure the target, the signed field lines, and the one field
            // automatically supplied by the raw client. Stay on either side
            // of the narrow band where identical requests vary on S3.
            let fixed = format!("/{bucket}/{key}").len()
                + "content-length: 2\r\n".len()
                + signed
                    .headers()
                    .map(|(k, v)| k.len() + v.len() + 4)
                    .sum::<usize>();
            let send = |size: usize, body: &[u8]| {
                let padding = size - fixed;
                let fields = names.iter().enumerate().map(|(index, name)| {
                    let len = padding / names.len() + usize::from(index < padding % names.len());
                    (*name, "p".repeat(len))
                });
                send_signed_request("PUT", &url, body, fields)
            };
            let accepted = send(7980, b"ok");
            let rejected = send(8000, b"no");
            let read = raw_object("GET", &bucket, key);
            cases.push((accepted, rejected, read));
        }
        delete_all_and_bucket(CTX.client(), &bucket, &keys).await;
        for (accepted, rejected, read) in cases {
            assert_eq!(accepted.status, 200, "{}", accepted.body);
            assert_shape(
                "signed header section overflow",
                &rejected,
                &shape()
                    .status(400)
                    .headers(error_response_headers())
                    .body(expected_error::request_header_section_too_large(8192)),
            );
            assert_eq!(read.status, 200);
            assert_eq!(read.body, "ok");
        }
    });
}

#[test]
fn test_put_metadata_padded_groups_preserve_object_on_invalid_charset() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let key = "encoded-groups";
        let mut cases = Vec::new();
        for repeated in [false, true] {
            let mut headers = vec![
                ("content-encoding", ""),
                ("x-amz-meta-a", "=?UTF-8?B?YQ==Yg==?="),
                ("x-amz-meta-b", "=?UTF-8?B?YWI=Yw==?="),
                ("x-amz-meta-c", "=?UTF-8?B?YQ==Yg?="),
                ("x-amz-meta-d", "=?UTF-8?B?YQ=A?="),
                ("x-amz-meta-e", "=?UTF-8?B?ww==qQ==?="),
                ("x-amz-meta-f", "=?UTF-8?Q?=C3=A9=0Ab?="),
                ("x-amz-meta-g", "=?UTF-8?Q?a=0D=0Ab?="),
                ("x-amz-meta-h", "=?UTF-8?Q?a=0Ab?="),
                ("x-amz-meta-h", "=?UTF-8?Q?=C3=A9?="),
            ];
            if repeated {
                headers.push(("content-encoding", "gzip"));
            }
            let put = raw_object_with("PUT", &bucket, key, b"original", &headers);
            let bad = raw_object_with(
                "PUT",
                &bucket,
                key,
                b"replacement",
                &[("x-amz-meta-a", "=?BAD?B?YQ==Yg==?=")],
            );
            let head = raw_object("HEAD", &bucket, key);
            let get = raw_object("GET", &bucket, key);
            cases.push((put, bad, head, get));
        }
        delete_all_and_bucket(CTX.client(), &bucket, &[key.to_owned()]).await;
        for (put, bad, head, get) in cases {
            assert_eq!(put.status, 200, "{}", put.body);
            let expected = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InvalidArgument</Code>\
                <Message>Invalid header value.</Message><ArgumentName>x-amz-meta-a</ArgumentName>\
                <ArgumentValue>=?BAD?B?YQ==Yg==?=</ArgumentValue><RequestId>{request_id}</RequestId>\
                <HostId>{host_id}</HostId></Error>";
            assert_shape(
                "unsupported charset after padded Base64",
                &bad,
                &shape()
                    .status(400)
                    .headers(error_response_headers())
                    .body(expected),
            );
            assert_eq!(get.body, "original");
            for response in [head, get] {
                assert_eq!(response.status, 200);
                assert_eq!(response_header(&response.headers, "content-encoding"), None);
                for (field, expected) in [
                    ("a", "ab"),
                    ("b", "abc"),
                    ("c", "=?UTF-8?B?YQ==Yg?="),
                    ("d", "a"),
                    ("e", "=?UTF-8?B?w6k=?="),
                    ("f", "=?UTF-8?Q?=C3=A9=0Ab?="),
                    ("g", "a  b"),
                    ("h", "=?UTF-8?Q?a=0Ab,=C3=A9?="),
                ] {
                    let name = format!("x-amz-meta-{field}");
                    assert_eq!(
                        response_header(&response.headers, &name).as_deref(),
                        Some(expected),
                        "{name}"
                    );
                }
            }
        }
    });
}

#[test]
fn test_put_metadata_utf16_word_boundaries() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let key = "encoded-boundary";
        let quoted = format!(
            "=?UTF-8?Q?{}=F0=9F=98=80{}?=",
            "a".repeat(33),
            "b".repeat(33)
        );
        let base64 = format!(
            "=?UTF-8?Q?{}=F0=9F=98=80{}?=",
            "=C3=A9".repeat(14),
            "=C3=A9".repeat(14)
        );
        let intact = format!("=?UTF-8?Q?=F0=9F=98=80{}?=", "a".repeat(66));
        let put = raw_object_with(
            "PUT",
            &bucket,
            key,
            b"data",
            &[
                ("x-amz-meta-q", &quoted),
                ("x-amz-meta-b", &base64),
                ("x-amz-meta-intact", &intact),
            ],
        );
        let head = raw_object("HEAD", &bucket, key);
        let get = raw_object("GET", &bucket, key);
        delete_all_and_bucket(CTX.client(), &bucket, &[key.to_owned()]).await;
        assert_eq!(put.status, 200, "{}", put.body);
        for response in [&head, &get] {
            assert_eq!(response.status, 200);
            let field = |name| response_header(&response.headers, name).unwrap();
            assert_eq!(
                field("x-amz-meta-intact"),
                format!(
                    "=?UTF-8?Q?=F0=9F=98=80{}?= =?UTF-8?Q?{}?=",
                    "a".repeat(32),
                    "a".repeat(34)
                )
            );
        }
        // Repeated reads of the same object show that HEAD splits the
        // surrogate pair, while GET starts its second word with the emoji.
        assert_eq!(
            response_header(&head.headers, "x-amz-meta-q").unwrap(),
            format!(
                "=?UTF-8?Q?{}=3F?= =?UTF-8?Q?=3F{}?=",
                "a".repeat(33),
                "b".repeat(33)
            )
        );
        assert_eq!(
            response_header(&get.headers, "x-amz-meta-q").unwrap(),
            format!(
                "=?UTF-8?Q?{}?= =?UTF-8?Q?=F0=9F=98=80{}?=",
                "a".repeat(33),
                "b".repeat(33)
            )
        );
        assert_eq!(
            response_header(&head.headers, "x-amz-meta-b").unwrap(),
            "=?UTF-8?B?w6nDqcOpw6nDqcOpw6nDqcOpw6nDqcOpw6nDqT8=?= \
             =?UTF-8?B?P8Opw6nDqcOpw6nDqcOpw6nDqcOpw6nDqcOpw6k=?="
        );
        assert_eq!(
            response_header(&get.headers, "x-amz-meta-b").unwrap(),
            "=?UTF-8?B?w6nDqcOpw6nDqcOpw6nDqcOpw6nDqcOpw6nDqQ==?= \
             =?UTF-8?B?8J+YgMOpw6nDqcOpw6nDqcOpw6nDqcOpw6nDqcOpw6k=?="
        );
    });
}

#[test]
fn test_put_metadata_signed_q_invalid_charset_preserves_original() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let key = "signed-q";
        let put = raw_object_with(
            "PUT",
            &bucket,
            key,
            b"original",
            &[("x-amz-meta-a", "=?UTF-8?Q?a=-1b?=")],
        );
        let rejected = raw_object_with(
            "PUT",
            &bucket,
            key,
            b"replacement",
            &[("x-amz-meta-a", "=?BAD?Q?=-1?=")],
        );
        let read = raw_object("GET", &bucket, key);
        delete_all_and_bucket(CTX.client(), &bucket, &[key.to_owned()]).await;
        assert_eq!(put.status, 200, "{}", put.body);
        assert_shape(
            "unsupported charset before empty Q result",
            &rejected,
            &shape().status(400).headers(error_response_headers()).body(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InvalidArgument</Code>\
                <Message>Invalid header value.</Message><ArgumentName>x-amz-meta-a</ArgumentName>\
                <ArgumentValue>=?BAD?Q?=-1?=</ArgumentValue><RequestId>{request_id}</RequestId>\
                <HostId>{host_id}</HostId></Error>",
            ),
        );
        assert_eq!(read.status, 200);
        assert_eq!(read.body, "original");
        assert_eq!(
            response_header(&read.headers, "x-amz-meta-a").as_deref(),
            Some("a")
        );
    });
}

#[test]
fn test_put_metadata_decoding_on_get_and_head() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let key = "metadata-charsets";
        let cases = [
            ("x-amz-meta-end", "=?UTF-8?Q?a=-1=GG?=", "a"),
            (
                "x-amz-meta-neg",
                "=?UTF-8?Q?a=-2b?=",
                "=?UTF-8?Q?a=EF=BF=BDb?=",
            ),
            ("x-amz-meta-plus", "=?UTF-8?Q?a=+1b?=", "=?UTF-8?Q?a=+1b?="),
            (
                "x-amz-meta-ff",
                "=?UTF-8?Q?a=FFb?=",
                "=?UTF-8?Q?a=EF=BF=BDb?=",
            ),
            (
                "x-amz-meta-be",
                "=?UTF-16BE?Q?=D8=00=00=41=00=42?=",
                "=?UTF-8?B?77+9Qg==?=",
            ),
            (
                "x-amz-meta-le",
                "=?UTF-16LE?Q?=00=D8=41=00=42=00?=",
                "=?UTF-8?B?77+9Qg==?=",
            ),
            (
                "x-amz-meta-partial",
                "=?UTF-16?Q?=D8=00=41?=",
                "=?UTF-8?B?77+9?=",
            ),
            (
                "x-amz-meta-low",
                "=?UTF-16?Q?=DC=00=00=41?=",
                "=?UTF-8?B?77+9QQ==?=",
            ),
            ("x-amz-meta-ascii", "=?ASCII?Q?=E9?=", "=?UTF-8?B?77+9?="),
            (
                "x-amz-meta-pair",
                "=?ascii?Q?=C3=A9?=",
                "=?UTF-8?B?77+977+9?=",
            ),
            ("x-amz-meta-us", "=?US-ASCII?Q?=E9?=", "=?UTF-8?B?w6k=?="),
            ("x-amz-meta-b64", "=?ASCII?B?6Q==?=", "=?UTF-8?B?77+9?="),
            ("x-amz-meta-iso", "=?iso646-us?Q?=E9?=", "=?UTF-8?B?77+9?="),
        ];
        let fields = cases.map(|(name, input, _)| (name, input));
        let put = raw_object_with("PUT", &bucket, key, b"data", &fields);
        let head = raw_object("HEAD", &bucket, key);
        let get = raw_object("GET", &bucket, key);
        delete_all_and_bucket(CTX.client(), &bucket, &[key.to_owned()]).await;
        assert_eq!(put.status, 200, "{}", put.body);
        for response in [head, get] {
            assert_eq!(response.status, 200);
            for (name, input, expected) in cases {
                assert_eq!(
                    response_header(&response.headers, name).as_deref(),
                    Some(expected),
                    "{input}"
                );
            }
        }
    });
}
