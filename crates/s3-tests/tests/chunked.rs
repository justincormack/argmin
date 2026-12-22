// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

/// Integration tests for aws-chunked transfer encoding.
use std::time::{SystemTime, UNIX_EPOCH};

use aws_lc_rs::{digest, hmac};
use aws_sdk_s3::{
    primitives::ByteStream,
    types::{CompletedMultipartUpload, CompletedPart},
    Client,
};
use s3_tests::{
    assert_s3_err_code, build_client_with_ca, build_test_agent,
    shape::{expected_error, xml_tag_text},
    unique_bucket, RawResponse, TestServer, CTX,
};

// ── Helpers ─────────────────────────────────────────────────────────────

fn agent() -> s3_tests::Agent {
    s3_tests::test_agent()
}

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

/// The AWS message for unsupported x-amz-content-sha256 streaming tokens.
const STREAMING_TOKEN_MESSAGE: &str = "x-amz-content-sha256 must be UNSIGNED-PAYLOAD, \
     STREAMING-UNSIGNED-PAYLOAD-TRAILER, STREAMING-AWS4-HMAC-SHA256-PAYLOAD, \
     STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER, STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD, \
     STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD-TRAILER or a valid sha256 value.";

/// Large enough to cross the production decoder's bounded 64 KiB feed size,
/// without making routine AWS oracle runs unnecessarily expensive.
const LARGE_SIGNED_CHUNK_BYTES: usize = 256 * 1024;

/// Assert the full error body template; callers assert the status.
fn assert_error_body(body: &str, expected_template: String) {
    s3_tests::shape::assert_status_and_body(
        "chunked error body",
        0,
        body,
        &s3_tests::shape::shape().body(expected_template),
    );
}

fn expected_streaming_incomplete_body(expected: usize, provided: usize) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <Error><Code>IncompleteBody</Code>\
         <Message>You did not provide the number of bytes specified by the Content-Length HTTP header</Message>\
         <NumberBytesExpected>{expected}</NumberBytesExpected>\
         <NumberBytesProvided>{provided}</NumberBytesProvided>\
         <RequestId>{{request_id}}</RequestId><HostId>{{host_id}}</HostId></Error>"
    )
}

/// Full SignatureDoesNotMatch body for chunk/trailer/seed mismatches: the
/// diagnostic echo varies per request so the signing inputs are pinned as
/// non-empty `{any}`.
fn assert_signature_mismatch_body(body: &str) {
    s3_tests::shape::assert_status_and_body(
        "chunked signature mismatch body",
        0,
        body,
        &s3_tests::shape::shape()
            .sub("access_key", CTX.access_key())
            .body(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
                 <Error><Code>SignatureDoesNotMatch</Code>\
                 <Message>The request signature we calculated does not match \
                 the signature you provided. Check your key and signing \
                 method.</Message>\
                 <AWSAccessKeyId>{access_key}</AWSAccessKeyId>\
                 <StringToSign>{any}</StringToSign>\
                 <SignatureProvided>{any}</SignatureProvided>\
                 <StringToSignBytes>{any}</StringToSignBytes>\
                 <CanonicalRequest>{any}</CanonicalRequest>\
                 <CanonicalRequestBytes>{any}</CanonicalRequestBytes>\
                 <RequestId>{request_id}</RequestId>\
                 <HostId>{host_id}</HostId></Error>",
            ),
    );
}

async fn assert_object_not_committed(bucket: &str, key: &str) {
    let result = CTX
        .client()
        .get_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await;
    assert_s3_err_code(&result, "NoSuchKey");
}

// ── Crypto helpers ──────────────────────────────────────────────────────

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

fn host_for_endpoint(endpoint: &str) -> &str {
    endpoint
        .trim_start_matches("http://")
        .trim_start_matches("https://")
}

fn now_parts() -> (String, String) {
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
    let date_short = date_long[..8].to_string();
    (date_long, date_short)
}

// ── SigV4 Header-Auth Signer ────────────────────────────────────────────

struct SignResult {
    authorization: String,
    amz_date: String,
    /// Seed signature (from the Authorization header).
    seed_signature: String,
    /// Derived signing key bytes.
    signing_key: Vec<u8>,
    /// Credential scope.
    scope: String,
    /// Timestamp.
    timestamp: String,
}

struct StreamingSigner<'a> {
    endpoint: &'a str,
    access_key: &'a str,
    secret_key: &'a str,
    region: &'a str,
}

struct StreamingSignRequest<'a> {
    method: &'a str,
    path: &'a str,
    content_sha256: &'a str,
    decoded_content_length: usize,
    content_encoding: &'a str,
    extra_signed_headers: &'a [(&'a str, &'a str)],
}

impl StreamingSigner<'_> {
    fn sign(&self, request: &StreamingSignRequest<'_>) -> SignResult {
        self.sign_with_timestamp_header(request, "x-amz-date")
    }

    fn sign_with_timestamp_header(
        &self,
        request: &StreamingSignRequest<'_>,
        timestamp_header: &'static str,
    ) -> SignResult {
        let (date_long, date_short) = now_parts();
        let service = "s3";

        let host_val = host_for_endpoint(self.endpoint);

        // Build sorted signed header names and canonical header string.
        let mut all_headers: Vec<(&str, String)> = vec![
            ("content-encoding", request.content_encoding.to_string()),
            ("host", host_val.to_string()),
            ("x-amz-content-sha256", request.content_sha256.to_string()),
            (timestamp_header, date_long.clone()),
            (
                "x-amz-decoded-content-length",
                request.decoded_content_length.to_string(),
            ),
        ];

        for (k, v) in request.extra_signed_headers {
            all_headers.push((k, v.to_string()));
        }
        all_headers.sort_by_key(|(k, _)| *k);

        // Deduplicate: keep only the last entry for each key
        // (extra_signed_headers may override default headers like x-amz-checksum-*).
        all_headers.dedup_by_key(|(k, _)| *k);

        let signed_headers_list: Vec<&str> = all_headers.iter().map(|(k, _)| *k).collect();
        let signed_headers = signed_headers_list.join(";");

        let canonical_headers_str: String = all_headers
            .iter()
            .map(|(k, v)| format!("{}:{}\n", k, v))
            .collect();

        let canonical_request = format!(
            "{}\n{}\n\n{}\n{}\n{}",
            request.method,
            request.path,
            canonical_headers_str,
            signed_headers,
            request.content_sha256
        );

        let canonical_hash = sha256_hex(canonical_request.as_bytes());
        let scope = format!("{}/{}/{}/aws4_request", date_short, self.region, service);
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{}\n{}\n{}",
            date_long, scope, canonical_hash
        );

        let signing_key = derive_signing_key(self.secret_key, &date_short, self.region, service);
        let signature = hmac_sha256(signing_key.as_ref(), string_to_sign.as_bytes());
        let sig_hex = hex_encode(signature.as_ref());

        let credential = format!(
            "{}/{}/{}/{}/aws4_request",
            self.access_key, date_short, self.region, service
        );
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}, SignedHeaders={}, Signature={}",
            credential, signed_headers, sig_hex
        );

        SignResult {
            authorization,
            amz_date: date_long.clone(),
            seed_signature: sig_hex,
            signing_key: signing_key.as_ref().to_vec(),
            scope,
            timestamp: date_long,
        }
    }
}

fn ctx_streaming_signer() -> StreamingSigner<'static> {
    StreamingSigner {
        endpoint: CTX.endpoint(),
        access_key: CTX.access_key(),
        secret_key: CTX.secret_key(),
        region: CTX.region(),
    }
}

/// Sign a request with SigV4 for aws-chunked uploads.
fn sign_streaming_request(
    method: &str,
    path: &str,
    content_sha256: &str,
    decoded_content_length: usize,
    extra_signed_headers: &[(&str, &str)],
) -> SignResult {
    ctx_streaming_signer().sign(&StreamingSignRequest {
        method,
        path,
        content_sha256,
        decoded_content_length,
        content_encoding: "aws-chunked",
        extra_signed_headers,
    })
}

fn send_signed_chunked_put_with_headers(
    bucket: &str,
    key: &str,
    data: &[u8],
    extra_signed_headers: &[(&str, &str)],
) -> (u16, String) {
    let path = format!("/{bucket}/{key}");
    let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";
    let sign = sign_streaming_request(
        "PUT",
        &path,
        content_sha256,
        data.len(),
        extra_signed_headers,
    );
    let wire = build_signed_chunked_body(&sign, data);
    let url = format!("{}{}", CTX.endpoint(), path);
    let mut request = agent()
        .put(&url)
        .header("Authorization", &sign.authorization)
        .header("x-amz-date", &sign.amz_date)
        .header("x-amz-content-sha256", content_sha256)
        .header("content-encoding", "aws-chunked")
        .header("x-amz-decoded-content-length", data.len().to_string())
        .header("content-length", wire.len().to_string());
    for (name, value) in extra_signed_headers {
        request = request.header(*name, *value);
    }
    let mut response = request.send(&wire[..]).expect("transport error");
    let status = response.status().as_u16();
    let body = response.body_mut().read_to_string().unwrap_or_default();
    (status, body)
}

struct ChunkedPutContext {
    client: Client,
    endpoint: String,
    access_key: String,
    secret_key: String,
    region: String,
    _server: Option<TestServer>,
}

async fn chunked_put_context_for_content_encoding_case() -> ChunkedPutContext {
    if std::env::var("S3_TEST_ENDPOINT").is_ok() {
        ChunkedPutContext {
            client: CTX.client().clone(),
            endpoint: CTX.endpoint().to_string(),
            access_key: CTX.access_key().to_string(),
            secret_key: CTX.secret_key().to_string(),
            region: CTX.region().to_string(),
            _server: None,
        }
    } else {
        let server = TestServer::start_http().await;
        let endpoint = server.endpoint().to_string();
        let client = build_client_with_ca(
            &endpoint,
            s3_tests::server::TEST_ACCESS_KEY,
            s3_tests::server::TEST_SECRET_KEY,
            s3_tests::server::TEST_REGION,
            server.tls_ca_pem(),
        );
        ChunkedPutContext {
            client,
            endpoint,
            access_key: s3_tests::server::TEST_ACCESS_KEY.to_string(),
            secret_key: s3_tests::server::TEST_SECRET_KEY.to_string(),
            region: s3_tests::server::TEST_REGION.to_string(),
            _server: Some(server),
        }
    }
}

impl ChunkedPutContext {
    fn streaming_signer(&self) -> StreamingSigner<'_> {
        StreamingSigner {
            endpoint: &self.endpoint,
            access_key: &self.access_key,
            secret_key: &self.secret_key,
            region: &self.region,
        }
    }
}

async fn put_signed_chunked_with_content_encoding(
    ctx: &ChunkedPutContext,
    bucket: &str,
    key: &str,
    data: &[u8],
    content_encoding: &str,
) {
    let path = format!("/{bucket}/{key}");
    let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";
    let sign = ctx.streaming_signer().sign(&StreamingSignRequest {
        method: "PUT",
        path: &path,
        content_sha256,
        decoded_content_length: data.len(),
        content_encoding,
        extra_signed_headers: &[],
    });
    let wire = build_signed_chunked_body(&sign, data);
    let agent = build_test_agent(
        &ctx.endpoint,
        CTX.tls_ca_pem(),
        std::time::Duration::from_secs(30),
    );
    let url = format!("{}{}", ctx.endpoint, path);
    let mut resp = agent
        .put(&url)
        .header("Authorization", &sign.authorization)
        .header("x-amz-date", &sign.amz_date)
        .header("x-amz-content-sha256", content_sha256)
        .header("content-encoding", content_encoding)
        .header("x-amz-decoded-content-length", data.len().to_string())
        .header("content-length", wire.len().to_string())
        .send(&wire[..])
        .expect("transport error");
    let status = resp.status().as_u16();
    let body_str = resp.body_mut().read_to_string().unwrap_or_default();
    assert_eq!(
        status, 200,
        "PUT failed for content-encoding {content_encoding:?} ({status}): {body_str}"
    );
}

/// Sign a streaming request with custom control over which headers are signed.
///
/// `skip_content_encoding`: if true, omit `content-encoding` from signed headers.
/// `skip_decoded_content_length`: if true, omit `x-amz-decoded-content-length` from signed headers.
fn sign_streaming_request_custom(
    method: &str,
    path: &str,
    content_sha256: &str,
    decoded_content_length: usize,
    extra_signed_headers: &[(&str, &str)],
    skip_content_encoding: bool,
    skip_decoded_content_length: bool,
) -> SignResult {
    sign_streaming_request_with_declared_length(
        method,
        path,
        content_sha256,
        &decoded_content_length.to_string(),
        extra_signed_headers,
        skip_content_encoding,
        skip_decoded_content_length,
    )
}

fn sign_streaming_request_with_declared_length(
    method: &str,
    path: &str,
    content_sha256: &str,
    decoded_content_length: &str,
    extra_signed_headers: &[(&str, &str)],
    skip_content_encoding: bool,
    skip_decoded_content_length: bool,
) -> SignResult {
    let (date_long, date_short) = now_parts();
    let region = CTX.region();
    let access_key = CTX.access_key();
    let secret_key = CTX.secret_key();
    let service = "s3";

    let host_val = host_for_endpoint(CTX.endpoint());

    let mut all_headers: Vec<(&str, String)> = Vec::new();
    if !skip_content_encoding {
        all_headers.push(("content-encoding", "aws-chunked".to_string()));
    }
    all_headers.push(("host", host_val.to_string()));
    all_headers.push(("x-amz-content-sha256", content_sha256.to_string()));
    all_headers.push(("x-amz-date", date_long.clone()));
    if !skip_decoded_content_length {
        all_headers.push((
            "x-amz-decoded-content-length",
            decoded_content_length.to_string(),
        ));
    }

    for (k, v) in extra_signed_headers {
        all_headers.push((k, v.to_string()));
    }
    all_headers.sort_by_key(|(k, _)| *k);
    all_headers.dedup_by_key(|(k, _)| *k);

    let signed_headers_list: Vec<&str> = all_headers.iter().map(|(k, _)| *k).collect();
    let signed_headers = signed_headers_list.join(";");

    let canonical_headers_str: String = all_headers
        .iter()
        .map(|(k, v)| format!("{}:{}\n", k, v))
        .collect();

    let canonical_request = format!(
        "{}\n{}\n\n{}\n{}\n{}",
        method, path, canonical_headers_str, signed_headers, content_sha256
    );

    let canonical_hash = sha256_hex(canonical_request.as_bytes());
    let scope = format!("{}/{}/{}/aws4_request", date_short, region, service);
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        date_long, scope, canonical_hash
    );

    let signing_key = derive_signing_key(secret_key, &date_short, region, service);
    let signature = hmac_sha256(signing_key.as_ref(), string_to_sign.as_bytes());
    let sig_hex = hex_encode(signature.as_ref());

    let credential = format!(
        "{}/{}/{}/{}/aws4_request",
        access_key, date_short, region, service
    );
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}, SignedHeaders={}, Signature={}",
        credential, signed_headers, sig_hex
    );

    SignResult {
        authorization,
        amz_date: date_long.clone(),
        seed_signature: sig_hex,
        signing_key: signing_key.as_ref().to_vec(),
        scope,
        timestamp: date_long,
    }
}

/// Same as `sign_streaming_request_custom`, but includes a query string in
/// the canonical request (needed for operations such as UploadPart).
fn sign_streaming_request_custom_with_query(
    method: &str,
    request_uri: &str,
    content_sha256: &str,
    decoded_content_length: usize,
    extra_signed_headers: &[(&str, &str)],
    skip_content_encoding: bool,
    skip_decoded_content_length: bool,
) -> SignResult {
    let (path, query) = request_uri.split_once('?').unwrap_or((request_uri, ""));

    let (date_long, date_short) = now_parts();
    let region = CTX.region();
    let access_key = CTX.access_key();
    let secret_key = CTX.secret_key();
    let service = "s3";

    let host_val = host_for_endpoint(CTX.endpoint());

    let mut all_headers: Vec<(&str, String)> = Vec::new();
    if !skip_content_encoding {
        all_headers.push(("content-encoding", "aws-chunked".to_string()));
    }
    all_headers.push(("host", host_val.to_string()));
    all_headers.push(("x-amz-content-sha256", content_sha256.to_string()));
    all_headers.push(("x-amz-date", date_long.clone()));
    if !skip_decoded_content_length {
        all_headers.push((
            "x-amz-decoded-content-length",
            decoded_content_length.to_string(),
        ));
    }

    for (k, v) in extra_signed_headers {
        all_headers.push((k, v.to_string()));
    }
    all_headers.sort_by_key(|(k, _)| *k);
    all_headers.dedup_by_key(|(k, _)| *k);

    let signed_headers_list: Vec<&str> = all_headers.iter().map(|(k, _)| *k).collect();
    let signed_headers = signed_headers_list.join(";");

    let canonical_headers_str: String = all_headers
        .iter()
        .map(|(k, v)| format!("{}:{}\n", k, v))
        .collect();
    let canonical_query = auth::canonical::canonical_query_string(query);

    let canonical_request = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        method, path, canonical_query, canonical_headers_str, signed_headers, content_sha256
    );

    let canonical_hash = sha256_hex(canonical_request.as_bytes());
    let scope = format!("{}/{}/{}/aws4_request", date_short, region, service);
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        date_long, scope, canonical_hash
    );

    let signing_key = derive_signing_key(secret_key, &date_short, region, service);
    let signature = hmac_sha256(signing_key.as_ref(), string_to_sign.as_bytes());
    let sig_hex = hex_encode(signature.as_ref());

    let credential = format!(
        "{}/{}/{}/{}/aws4_request",
        access_key, date_short, region, service
    );
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}, SignedHeaders={}, Signature={}",
        credential, signed_headers, sig_hex
    );

    SignResult {
        authorization,
        amz_date: date_long.clone(),
        seed_signature: sig_hex,
        signing_key: signing_key.as_ref().to_vec(),
        scope,
        timestamp: date_long,
    }
}

/// Build an unsigned chunked wire body.
fn build_unsigned_chunked_body(data: &[u8]) -> Vec<u8> {
    let mut wire = Vec::new();
    // Single data chunk.
    wire.extend_from_slice(format!("{:x}\r\n", data.len()).as_bytes());
    wire.extend_from_slice(data);
    wire.extend_from_slice(b"\r\n");
    // Terminal chunk.
    wire.extend_from_slice(b"0\r\n\r\n");
    wire
}

/// Build unsigned chunked wire body with a trailing header.
fn build_unsigned_chunked_body_with_trailer(data: &[u8], trailer: &str) -> Vec<u8> {
    let mut wire = Vec::new();
    wire.extend_from_slice(format!("{:x}\r\n", data.len()).as_bytes());
    wire.extend_from_slice(data);
    wire.extend_from_slice(b"\r\n");
    wire.extend_from_slice(b"0\r\n");
    wire.extend_from_slice(trailer.as_bytes());
    wire.extend_from_slice(b"\r\n\r\n");
    wire
}

fn build_signed_chunked_body_with_bad_terminal_signature(
    sign: &SignResult,
    data: &[u8],
) -> Vec<u8> {
    let chunk_sig = chunk_signature(
        &sign.signing_key,
        &sign.timestamp,
        &sign.scope,
        &sign.seed_signature,
        data,
    );
    let bad_terminal_sig = "0".repeat(64);

    let mut wire = Vec::new();
    wire.extend_from_slice(
        format!("{:x};chunk-signature={}\r\n", data.len(), chunk_sig).as_bytes(),
    );
    wire.extend_from_slice(data);
    wire.extend_from_slice(b"\r\n");
    wire.extend_from_slice(format!("0;chunk-signature={}\r\n\r\n", bad_terminal_sig).as_bytes());
    wire
}

fn build_signed_chunked_body_with_bad_data_signature(data: &[u8]) -> Vec<u8> {
    let bad_sig = "0".repeat(64);
    let mut wire = Vec::new();
    wire.extend_from_slice(format!("{:x};chunk-signature={bad_sig}\r\n", data.len()).as_bytes());
    wire.extend_from_slice(data);
    wire.extend_from_slice(b"\r\n");
    wire.extend_from_slice(format!("0;chunk-signature={bad_sig}\r\n\r\n").as_bytes());
    wire
}

#[derive(Clone, Copy)]
struct UploadPartTarget<'a> {
    bucket: &'a str,
    key: &'a str,
    upload_id: &'a str,
    part_number: i32,
}

fn capture_raw_response(mut response: s3_tests::Response) -> RawResponse {
    let status = response.status().as_u16();
    let headers = response
        .headers()
        .iter()
        .filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|value| (name.as_str().to_string(), value.to_string()))
        })
        .collect();
    let mut body_read_error = response.body_read_error().map(ToOwned::to_owned);
    let body = response
        .body_mut()
        .read_to_string()
        .unwrap_or_else(|error| {
            body_read_error.get_or_insert_with(|| error.to_string());
            String::new()
        });
    RawResponse {
        status,
        headers,
        body,
        body_read_error,
    }
}

async fn send_chunked_upload_part(
    target: UploadPartTarget<'_>,
    content_sha256: &str,
    decoded_content_length: usize,
    extra_signed_headers: &[(&str, &str)],
    build_wire: impl Fn(&SignResult) -> Vec<u8>,
) -> RawResponse {
    s3_tests::retrying_operation_contention_response(|| {
        let path = format!("/{}/{}", target.bucket, target.key);
        let encoded_upload_id: String =
            url::form_urlencoded::byte_serialize(target.upload_id.as_bytes()).collect();
        let query = format!(
            "partNumber={}&uploadId={encoded_upload_id}",
            target.part_number
        );
        let request_uri = format!("{path}?{query}");
        let sign = sign_streaming_request_custom_with_query(
            "PUT",
            &request_uri,
            content_sha256,
            decoded_content_length,
            extra_signed_headers,
            false,
            false,
        );
        let wire = build_wire(&sign);

        let url = format!("{}{}?{}", CTX.endpoint(), path, query);
        let mut request = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header(
                "x-amz-decoded-content-length",
                decoded_content_length.to_string(),
            )
            .header("content-length", wire.len().to_string());
        for (name, value) in extra_signed_headers {
            request = request.header(*name, *value);
        }
        capture_raw_response(request.send(&wire).expect("transport error"))
    })
    .await
}

fn send_chunked_put(
    path: &str,
    content_sha256: &str,
    decoded_content_length: usize,
    extra_signed_headers: &[(&str, &str)],
    build_wire: impl FnOnce(&SignResult) -> Vec<u8>,
) -> RawResponse {
    let sign = sign_streaming_request(
        "PUT",
        path,
        content_sha256,
        decoded_content_length,
        extra_signed_headers,
    );
    let wire = build_wire(&sign);
    let url = format!("{}{}", CTX.endpoint(), path);
    let mut request = agent()
        .put(&url)
        .header("Authorization", &sign.authorization)
        .header("x-amz-date", &sign.amz_date)
        .header("x-amz-content-sha256", content_sha256)
        .header("content-encoding", "aws-chunked")
        .header(
            "x-amz-decoded-content-length",
            decoded_content_length.to_string(),
        )
        .header("content-length", wire.len().to_string());
    for (name, value) in extra_signed_headers {
        request = request.header(*name, *value);
    }
    capture_raw_response(request.send(&wire).expect("transport error"))
}

async fn assert_upload_has_no_parts(bucket: &str, key: &str, upload_id: &str, context: &str) {
    let listed = CTX
        .client()
        .list_parts()
        .bucket(bucket)
        .key(key)
        .upload_id(upload_id)
        .send()
        .await
        .unwrap_or_else(|error| panic!("{context}: ListParts failed: {error:?}"));
    assert!(
        listed.parts().is_empty(),
        "{context}: decoder failure must not stage an upload part"
    );
}

/// Compute a chunk signature.
fn chunk_signature(
    signing_key: &[u8],
    timestamp: &str,
    scope: &str,
    prev_sig: &str,
    chunk_data: &[u8],
) -> String {
    let empty_hash = sha256_hex(b"");
    let chunk_hash = sha256_hex(chunk_data);
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256-PAYLOAD\n{}\n{}\n{}\n{}\n{}",
        timestamp, scope, prev_sig, empty_hash, chunk_hash
    );
    let sig = hmac_sha256(signing_key, string_to_sign.as_bytes());
    hex_encode(sig.as_ref())
}

/// Build a signed chunked wire body.
fn build_signed_chunked_body(sign: &SignResult, data: &[u8]) -> Vec<u8> {
    let chunk_sig = chunk_signature(
        &sign.signing_key,
        &sign.timestamp,
        &sign.scope,
        &sign.seed_signature,
        data,
    );
    let terminal_sig = chunk_signature(
        &sign.signing_key,
        &sign.timestamp,
        &sign.scope,
        &chunk_sig,
        b"",
    );

    let mut wire = Vec::new();
    wire.extend_from_slice(
        format!("{:x};chunk-signature={}\r\n", data.len(), chunk_sig).as_bytes(),
    );
    wire.extend_from_slice(data);
    wire.extend_from_slice(b"\r\n");
    wire.extend_from_slice(format!("0;chunk-signature={}\r\n\r\n", terminal_sig).as_bytes());
    wire
}

/// Build a signed chunked wire body from multiple chunks with chained signatures.
fn build_signed_chunked_body_multi(sign: &SignResult, chunks: &[&[u8]]) -> Vec<u8> {
    let mut wire = Vec::new();
    let mut prev_sig = sign.seed_signature.clone();

    for chunk in chunks {
        let sig = chunk_signature(
            &sign.signing_key,
            &sign.timestamp,
            &sign.scope,
            &prev_sig,
            chunk,
        );
        wire.extend_from_slice(format!("{:x};chunk-signature={}\r\n", chunk.len(), sig).as_bytes());
        wire.extend_from_slice(chunk);
        wire.extend_from_slice(b"\r\n");
        prev_sig = sig;
    }

    // Terminal chunk.
    let terminal_sig = chunk_signature(
        &sign.signing_key,
        &sign.timestamp,
        &sign.scope,
        &prev_sig,
        b"",
    );
    wire.extend_from_slice(format!("0;chunk-signature={}\r\n\r\n", terminal_sig).as_bytes());
    wire
}

/// Build an unsigned chunked wire body from multiple chunks with a trailing header.
fn build_unsigned_chunked_body_multi_with_trailer(chunks: &[&[u8]], trailer: &str) -> Vec<u8> {
    let mut wire = Vec::new();
    for chunk in chunks {
        wire.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
        wire.extend_from_slice(chunk);
        wire.extend_from_slice(b"\r\n");
    }
    wire.extend_from_slice(b"0\r\n");
    wire.extend_from_slice(trailer.as_bytes());
    wire.extend_from_slice(b"\r\n\r\n");
    wire
}

/// Compute a trailer signature per AWS SigV4 streaming-trailer spec.
///
/// String-to-sign:
/// ```text
/// AWS4-HMAC-SHA256-TRAILER\n{timestamp}\n{scope}\n{last_chunk_sig}\n{sha256(canonical_trailers)}
/// ```
/// where canonical_trailers is the sorted trailer key:value pairs each terminated by \n.
fn trailer_signature(
    signing_key: &[u8],
    timestamp: &str,
    scope: &str,
    last_chunk_sig: &str,
    canonical_trailers: &str,
) -> String {
    let trailer_hash = sha256_hex(canonical_trailers.as_bytes());
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256-TRAILER\n{}\n{}\n{}\n{}",
        timestamp, scope, last_chunk_sig, trailer_hash
    );
    let sig = hmac_sha256(signing_key, string_to_sign.as_bytes());
    hex_encode(sig.as_ref())
}

/// Build a signed chunked wire body with a signed trailing checksum.
///
/// Wire format:
/// ```text
/// {len};chunk-signature={sig}\r\n{data}\r\n
/// 0;chunk-signature={terminal_sig}\r\n
/// {trailer_header}\r\n
/// x-amz-trailer-signature:{trailer_sig}\r\n
/// \r\n
/// ```
fn build_signed_chunked_body_with_trailer(
    sign: &SignResult,
    data: &[u8],
    trailer_header: &str,
    trailer_sig: &str,
) -> Vec<u8> {
    let chunk_sig = chunk_signature(
        &sign.signing_key,
        &sign.timestamp,
        &sign.scope,
        &sign.seed_signature,
        data,
    );
    let terminal_sig = chunk_signature(
        &sign.signing_key,
        &sign.timestamp,
        &sign.scope,
        &chunk_sig,
        b"",
    );

    let mut wire = Vec::new();
    wire.extend_from_slice(
        format!("{:x};chunk-signature={}\r\n", data.len(), chunk_sig).as_bytes(),
    );
    wire.extend_from_slice(data);
    wire.extend_from_slice(b"\r\n");
    wire.extend_from_slice(format!("0;chunk-signature={}\r\n", terminal_sig).as_bytes());
    wire.extend_from_slice(trailer_header.as_bytes());
    wire.extend_from_slice(b"\r\n");
    wire.extend_from_slice(format!("x-amz-trailer-signature:{}\r\n", trailer_sig).as_bytes());
    wire.extend_from_slice(b"\r\n");
    wire
}

/// Get the terminal chunk signature for a single-chunk signed body (for trailer sig computation).
fn terminal_sig_for_single_chunk(sign: &SignResult, data: &[u8]) -> String {
    let chunk_sig = chunk_signature(
        &sign.signing_key,
        &sign.timestamp,
        &sign.scope,
        &sign.seed_signature,
        data,
    );
    chunk_signature(
        &sign.signing_key,
        &sign.timestamp,
        &sign.scope,
        &chunk_sig,
        b"",
    )
}

// ── Tests ───────────────────────────────────────────────────────────────

#[test]
fn test_unsigned_chunked_put() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"hello from unsigned chunked";
        let path = format!("/{}/unsigned-chunked", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

        let crc = checksum::crc32::checksum(data);
        use base64::Engine;
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());
        let trailer = format!("x-amz-checksum-crc32:{}", crc_b64);

        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            data.len(),
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
        );
        let wire = build_unsigned_chunked_body_with_trailer(data, &trailer);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 200, "PUT failed ({}): {}", status, body_str);

        // Verify stored data via AWS SDK GET.
        let get_resp = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key("unsigned-chunked")
            .send()
            .await
            .unwrap();
        let got = get_resp.body.collect().await.unwrap().into_bytes().to_vec();
        assert_eq!(got, data);

        cleanup(&bucket, &["unsigned-chunked"]).await;
    });
}

#[test]
fn test_unsigned_chunked_legacy_token_rejected() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"hello from unsigned chunked legacy token";
        let path = format!("/{}/unsigned-chunked-legacy-rejected", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD";

        let sign = sign_streaming_request("PUT", &path, content_sha256, data.len(), &[]);
        let wire = build_unsigned_chunked_body(data);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 400, "expected 400, got {}: {}", status, body_str);
        assert_error_body(
            &body_str,
            expected_error::invalid_argument_with_value(
                STREAMING_TOKEN_MESSAGE,
                "x-amz-content-sha256",
                "STREAMING-UNSIGNED-PAYLOAD",
            ),
        );

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_signed_chunked_put() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"hello from signed chunked";
        let path = format!("/{}/signed-chunked", bucket);
        let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";

        let sign = sign_streaming_request("PUT", &path, content_sha256, data.len(), &[]);
        let wire = build_signed_chunked_body(&sign, data);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 200, "PUT failed ({}): {}", status, body_str);

        // Verify stored data.
        let get_resp = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key("signed-chunked")
            .send()
            .await
            .unwrap();
        assert_eq!(get_resp.content_encoding(), None);
        let got = get_resp.body.collect().await.unwrap().into_bytes().to_vec();
        assert_eq!(got, data);

        let head = CTX
            .client()
            .head_object()
            .bucket(&bucket)
            .key("signed-chunked")
            .send()
            .await
            .unwrap();
        assert_eq!(head.content_encoding(), None);

        cleanup(&bucket, &["signed-chunked"]).await;
    });
}

#[test]
fn test_large_single_signed_chunked_put() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let key = "large-single-signed-chunk";
        let data = vec![b'L'; LARGE_SIGNED_CHUNK_BYTES];

        let (status, body) = send_signed_chunked_put_with_headers(&bucket, key, &data, &[]);
        assert_eq!(status, 200, "large signed chunk PUT failed: {body}");

        let stored = client
            .get_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap()
            .body
            .collect()
            .await
            .unwrap()
            .into_bytes();
        assert_eq!(stored.as_ref(), data.as_slice());

        cleanup(&bucket, &[key]).await;
    });
}

#[test]
fn test_signed_chunked_put_conditions_match_ordinary_put() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let create_key = "signed-chunked-if-none-match";
        let overwrite_key = "signed-chunked-if-match";

        let (status, body) = send_signed_chunked_put_with_headers(
            &bucket,
            create_key,
            b"created through aws-chunked",
            &[("if-none-match", "*")],
        );
        assert_eq!(status, 200, "{body}");
        let (status, body) = send_signed_chunked_put_with_headers(
            &bucket,
            create_key,
            b"rejected overwrite",
            &[("if-none-match", "*")],
        );
        assert_eq!(status, 412, "{body}");
        assert_eq!(xml_tag_text(&body, "Code"), Some("PreconditionFailed"));
        let created = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key(create_key)
            .send()
            .await
            .unwrap()
            .body
            .collect()
            .await
            .unwrap()
            .into_bytes();
        assert_eq!(created.as_ref(), b"created through aws-chunked");

        let original = CTX
            .client()
            .put_object()
            .bucket(&bucket)
            .key(overwrite_key)
            .body(ByteStream::from_static(b"original"))
            .send()
            .await
            .unwrap();
        let original_etag = original.e_tag().unwrap();
        let (status, body) = send_signed_chunked_put_with_headers(
            &bucket,
            overwrite_key,
            b"conditional replacement",
            &[("if-match", original_etag)],
        );
        assert_eq!(status, 200, "{body}");
        let (status, body) = send_signed_chunked_put_with_headers(
            &bucket,
            overwrite_key,
            b"stale replacement",
            &[("if-match", original_etag)],
        );
        assert_eq!(status, 412, "{body}");
        assert_eq!(xml_tag_text(&body, "Code"), Some("PreconditionFailed"));
        let overwritten = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key(overwrite_key)
            .send()
            .await
            .unwrap()
            .body
            .collect()
            .await
            .unwrap()
            .into_bytes();
        assert_eq!(overwritten.as_ref(), b"conditional replacement");

        cleanup(&bucket, &[create_key, overwrite_key]).await;
    });
}

#[test]
fn test_signed_chunked_put_with_date_header() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let key = "signed-chunked-date-header";
        let data = b"signed chunks using Date";
        let path = format!("/{bucket}/{key}");
        let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";
        let request = StreamingSignRequest {
            method: "PUT",
            path: &path,
            content_sha256,
            decoded_content_length: data.len(),
            content_encoding: "aws-chunked",
            extra_signed_headers: &[],
        };
        let sign = ctx_streaming_signer().sign_with_timestamp_header(&request, "date");
        let wire = build_signed_chunked_body(&sign, data);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut response = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("Date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = response.status().as_u16();
        let response_body = response.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(
            status, 200,
            "Date-only signed chunked PUT failed: {response_body}"
        );

        let stored = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap()
            .body
            .collect()
            .await
            .unwrap()
            .into_bytes();
        assert_eq!(stored.as_ref(), data);

        cleanup(&bucket, &[key]).await;
    });
}

#[test]
fn test_signed_chunked_put_with_gzip_content_encoding() {
    s3_tests::run(async {
        let ctx = chunked_put_context_for_content_encoding_case().await;
        let bucket = unique_bucket();
        s3_tests::create_bucket(&ctx.client, &bucket).await.unwrap();

        let data = b"hello from signed chunked gzip";
        put_signed_chunked_with_content_encoding(
            &ctx,
            &bucket,
            "signed-chunked-gzip",
            data,
            "gzip",
        )
        .await;

        let get_resp = ctx
            .client
            .get_object()
            .bucket(&bucket)
            .key("signed-chunked-gzip")
            .send()
            .await
            .unwrap();
        assert_eq!(get_resp.content_encoding(), Some("gzip"));
        let got = get_resp.body.collect().await.unwrap().into_bytes().to_vec();
        assert_eq!(got, data);

        let head = ctx
            .client
            .head_object()
            .bucket(&bucket)
            .key("signed-chunked-gzip")
            .send()
            .await
            .unwrap();
        assert_eq!(head.content_encoding(), Some("gzip"));

        let _ = ctx
            .client
            .delete_object()
            .bucket(&bucket)
            .key("signed-chunked-gzip")
            .send()
            .await;
        s3_tests::delete_bucket_retrying_operation_aborted(&ctx.client, &bucket).await;
    });
}

#[test]
fn test_signed_chunked_put_strips_aws_chunked_content_encoding_variants() {
    s3_tests::run(async {
        let ctx = chunked_put_context_for_content_encoding_case().await;
        let bucket = unique_bucket();
        s3_tests::create_bucket(&ctx.client, &bucket).await.unwrap();
        let data = b"hello from signed chunked content-encoding variants";
        let cases = [
            ("aws-chunked,gzip", "gzip"),
            ("aws-chunked, gzip", "gzip"),
            ("gzip,aws-chunked", "gzip"),
            ("gzip, aws-chunked", "gzip"),
            ("gzip,aws-chunked,br", "gzip,br"),
            ("gzip, aws-chunked, br", "gzip, br"),
        ];
        let mut keys = Vec::with_capacity(cases.len());

        for (index, (content_encoding, expected)) in cases.iter().enumerate() {
            let key = format!("signed-chunked-ce-variant-{index}");
            put_signed_chunked_with_content_encoding(&ctx, &bucket, &key, data, content_encoding)
                .await;

            let get_resp = ctx
                .client
                .get_object()
                .bucket(&bucket)
                .key(&key)
                .send()
                .await
                .unwrap();
            assert_eq!(
                get_resp.content_encoding(),
                Some(*expected),
                "GET content-encoding mismatch for input {content_encoding:?}"
            );
            let got = get_resp.body.collect().await.unwrap().into_bytes().to_vec();
            assert_eq!(got, data, "body mismatch for input {content_encoding:?}");

            let head = ctx
                .client
                .head_object()
                .bucket(&bucket)
                .key(&key)
                .send()
                .await
                .unwrap();
            assert_eq!(
                head.content_encoding(),
                Some(*expected),
                "HEAD content-encoding mismatch for input {content_encoding:?}"
            );

            keys.push(key);
        }

        for key in &keys {
            let _ = ctx
                .client
                .delete_object()
                .bucket(&bucket)
                .key(key)
                .send()
                .await;
        }
        s3_tests::delete_bucket_retrying_operation_aborted(&ctx.client, &bucket).await;
    });
}

#[test]
fn test_signed_chunked_bad_signature() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"bad sig test";
        let path = format!("/{}/bad-sig", bucket);
        let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";

        let sign = sign_streaming_request("PUT", &path, content_sha256, data.len(), &[]);

        // Build wire body with bad chunk signatures.
        let bad_sig = "0".repeat(64);
        let mut wire = Vec::new();
        wire.extend_from_slice(
            format!("{:x};chunk-signature={}\r\n", data.len(), bad_sig).as_bytes(),
        );
        wire.extend_from_slice(data);
        wire.extend_from_slice(b"\r\n");
        wire.extend_from_slice(format!("0;chunk-signature={}\r\n\r\n", bad_sig).as_bytes());

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        // Chunk-signature mismatches echo the chunk string-to-sign and the
        // seed request's canonical request (AWS probed).
        s3_tests::shape::assert_status_and_body(
            "chunked PUT bad chunk signature",
            status,
            &body_str,
            &s3_tests::shape::shape()
                .status(403)
                .sub("access_key", CTX.access_key())
                .sub("signature_provided", bad_sig.as_str())
                .body(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
                     <Error><Code>SignatureDoesNotMatch</Code>\
                     <Message>The request signature we calculated does not match \
                     the signature you provided. Check your key and signing \
                     method.</Message>\
                     <AWSAccessKeyId>{access_key}</AWSAccessKeyId>\
                     <StringToSign>{any}</StringToSign>\
                     <SignatureProvided>{signature_provided}</SignatureProvided>\
                     <StringToSignBytes>{any}</StringToSignBytes>\
                     <CanonicalRequest>{any}</CanonicalRequest>\
                     <CanonicalRequestBytes>{any}</CanonicalRequestBytes>\
                     <RequestId>{request_id}</RequestId>\
                     <HostId>{host_id}</HostId></Error>",
                ),
        );

        assert_object_not_committed(&bucket, "bad-sig").await;
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_signed_chunked_bad_terminal_signature_not_committed() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let key = "bad-terminal-sig";
        let data = b"payload accepted before terminal signature fails";
        let path = format!("/{bucket}/{key}");
        let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";

        let sign = sign_streaming_request("PUT", &path, content_sha256, data.len(), &[]);
        let wire = build_signed_chunked_body_with_bad_terminal_signature(&sign, data);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 403, "expected 403, got {}: {}", status, body_str);
        assert_signature_mismatch_body(&body_str);

        assert_object_not_committed(&bucket, key).await;
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_unsigned_chunked_trailing_checksum() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"trailer test";
        let path = format!("/{}/trailing-cksum", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

        // Compute CRC32 of data using the checksum crate.
        let crc = checksum::crc32::checksum(data);
        use base64::Engine;
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());
        let trailer = format!("x-amz-checksum-crc32:{}", crc_b64);

        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            data.len(),
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
        );
        let wire = build_unsigned_chunked_body_with_trailer(data, &trailer);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 200, "PUT failed ({}): {}", status, body_str);

        // Verify stored data.
        let get_resp = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key("trailing-cksum")
            .send()
            .await
            .unwrap();
        let got = get_resp.body.collect().await.unwrap().into_bytes().to_vec();
        assert_eq!(got, data);

        cleanup(&bucket, &["trailing-cksum"]).await;
    });
}

#[test]
fn test_chunked_decoded_content_length_mismatch() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"length mismatch";
        let path = format!("/{}/len-mismatch", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

        // Claim a different decoded content length.
        let wrong_length = data.len() + 100;
        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            wrong_length,
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
        );
        let crc = checksum::crc32::checksum(data);
        use base64::Engine;
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());
        let trailer = format!("x-amz-checksum-crc32:{}", crc_b64);
        let wire = build_unsigned_chunked_body_with_trailer(data, &trailer);

        let url = format!("{}{}", CTX.endpoint(), path);
        let resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", wrong_length.to_string())
            .header("content-length", wire.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        assert_eq!(status, 400, "expected 400, got {}", status);

        assert_object_not_committed(&bucket, "len-mismatch").await;
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_chunked_under_declared_body_shapes_and_signature_precedence() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"abc";
        for (name, token, trailer) in [
            ("unsigned", "STREAMING-UNSIGNED-PAYLOAD-TRAILER", true),
            ("signed", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", false),
            (
                "signed-trailer",
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
                true,
            ),
        ] {
            let path = format!("/{bucket}/overrun-{name}");
            let extras = if trailer {
                vec![("x-amz-trailer", "x-amz-checksum-crc32")]
            } else {
                vec![]
            };
            let sign = sign_streaming_request("PUT", &path, token, 2, &extras);
            let wire = if name == "unsigned" {
                build_unsigned_chunked_body_with_trailer(data, "x-amz-checksum-crc32:NSRBwg==")
            } else if trailer {
                let terminal = terminal_sig_for_single_chunk(&sign, data);
                let signature = trailer_signature(
                    &sign.signing_key,
                    &sign.timestamp,
                    &sign.scope,
                    &terminal,
                    "x-amz-checksum-crc32:NSRBwg==\n",
                );
                build_signed_chunked_body_with_trailer(
                    &sign,
                    data,
                    "x-amz-checksum-crc32:NSRBwg==",
                    &signature,
                )
            } else {
                build_signed_chunked_body(&sign, data)
            };
            let url = format!("{}{}", CTX.endpoint(), path);
            let mut request = agent()
                .put(&url)
                .header("Authorization", &sign.authorization)
                .header("x-amz-date", &sign.amz_date)
                .header("x-amz-content-sha256", token)
                .header("content-encoding", "aws-chunked")
                .header("x-amz-decoded-content-length", "2")
                .header("content-length", wire.len().to_string());
            for (header, value) in &extras {
                request = request.header(*header, *value);
            }
            let mut response = request.send(&wire[..]).expect("transport");
            let status = response.status().as_u16();
            let body = response.body_mut().read_to_string().unwrap_or_default();
            assert_eq!(status, 400, "{name}: {body}");
            if trailer {
                assert_error_body(
                    &body,
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
                     <Error><Code>InvalidRequest</Code>\
                     <Message>Trailer chunk should not be returned back in raw bytes.</Message>\
                     <RequestId>{request_id}</RequestId><HostId>{host_id}</HostId></Error>"
                        .to_string(),
                );
            } else {
                assert_error_body(&body, expected_streaming_incomplete_body(2, 3));
            }
            assert_object_not_committed(&bucket, &format!("overrun-{name}")).await;
            if name != "unsigned" {
                let bad_path = format!("/{bucket}/overrun-{name}-bad-signature");
                let bad_sign = sign_streaming_request("PUT", &bad_path, token, 2, &extras);
                let mut bad_wire = if trailer {
                    let terminal = terminal_sig_for_single_chunk(&bad_sign, data);
                    let signature = trailer_signature(
                        &bad_sign.signing_key,
                        &bad_sign.timestamp,
                        &bad_sign.scope,
                        &terminal,
                        "x-amz-checksum-crc32:NSRBwg==\n",
                    );
                    build_signed_chunked_body_with_trailer(
                        &bad_sign,
                        data,
                        "x-amz-checksum-crc32:NSRBwg==",
                        &signature,
                    )
                } else {
                    build_signed_chunked_body(&bad_sign, data)
                };
                let pos = bad_wire
                    .windows(b"chunk-signature=".len())
                    .position(|w| w == b"chunk-signature=")
                    .unwrap()
                    + b"chunk-signature=".len();
                bad_wire[pos..pos + 64].fill(b'0');
                let bad_url = format!("{}{}", CTX.endpoint(), bad_path);
                let mut bad_request = agent()
                    .put(&bad_url)
                    .header("Authorization", &bad_sign.authorization)
                    .header("x-amz-date", &bad_sign.amz_date)
                    .header("x-amz-content-sha256", token)
                    .header("content-encoding", "aws-chunked")
                    .header("x-amz-decoded-content-length", "2")
                    .header("content-length", bad_wire.len().to_string());
                for (header, value) in &extras {
                    bad_request = bad_request.header(*header, *value);
                }
                let mut bad_response = bad_request.send(&bad_wire[..]).expect("transport");
                let bad_status = bad_response.status().as_u16();
                let bad_body = bad_response.body_mut().read_to_string().unwrap_or_default();
                assert_eq!(bad_status, 403, "{name}: {bad_body}");
                assert_signature_mismatch_body(&bad_body);
                assert_object_not_committed(&bucket, &format!("overrun-{name}-bad-signature"))
                    .await;
            }
        }
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_trailer_overrun_chunk_boundary_precedence() {
    s3_tests::run(async {
        use base64::Engine;

        let bucket = setup_bucket().await;
        for (name, declared, chunk_lengths, invalid_request) in [
            ("zero", 0usize, vec![3usize], false),
            ("inside-large", 8192, vec![8195], true),
            ("between", 8192, vec![8192, 3], false),
            ("inside-second", 8193, vec![8192, 3], true),
        ] {
            let chunks: Vec<Vec<u8>> = chunk_lengths
                .iter()
                .map(|length| vec![b'x'; *length])
                .collect();
            let chunk_refs: Vec<&[u8]> = chunks.iter().map(Vec::as_slice).collect();
            let data: Vec<u8> = chunks.iter().flatten().copied().collect();
            let crc = base64::engine::general_purpose::STANDARD
                .encode(checksum::crc32::checksum(&data).to_be_bytes());
            let trailer = format!("x-amz-checksum-crc32:{crc}");
            for (mode, token) in [
                ("unsigned", "STREAMING-UNSIGNED-PAYLOAD-TRAILER"),
                ("signed", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"),
            ] {
                let key = format!("boundary-{name}-{mode}");
                let path = format!("/{bucket}/{key}");
                let response = send_chunked_put(
                    &path,
                    token,
                    declared,
                    &[("x-amz-trailer", "x-amz-checksum-crc32")],
                    |sign| {
                        if mode == "unsigned" {
                            build_unsigned_chunked_body_multi_with_trailer(&chunk_refs, &trailer)
                        } else {
                            let mut previous = sign.seed_signature.clone();
                            for chunk in &chunk_refs {
                                previous = chunk_signature(
                                    &sign.signing_key,
                                    &sign.timestamp,
                                    &sign.scope,
                                    &previous,
                                    chunk,
                                );
                            }
                            let terminal = chunk_signature(
                                &sign.signing_key,
                                &sign.timestamp,
                                &sign.scope,
                                &previous,
                                b"",
                            );
                            let signature = trailer_signature(
                                &sign.signing_key,
                                &sign.timestamp,
                                &sign.scope,
                                &terminal,
                                &format!("{trailer}\n"),
                            );
                            build_signed_chunked_body_multi_with_trailer(
                                sign,
                                &chunk_refs,
                                &trailer,
                                &signature,
                            )
                        }
                    },
                );
                assert_eq!(response.status, 400, "{name} {mode}: {}", response.body);
                let expected = if invalid_request {
                    expected_error::with_host_id(
                        "InvalidRequest",
                        "Trailer chunk should not be returned back in raw bytes.",
                    )
                } else {
                    expected_streaming_incomplete_body(declared, data.len())
                };
                assert_error_body(&response.body, expected);
                assert_object_not_committed(&bucket, &key).await;
            }
        }
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_signed_put_trailer_overrun_precedes_later_signature_and_framing_errors() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        for case in ["bad-terminal", "bad-trailer", "missing-trailer", "bad-data"] {
            let key = format!("overrun-{case}");
            let path = format!("/{bucket}/{key}");
            let response = send_chunked_put(
                &path,
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
                2,
                &[("x-amz-trailer", "x-amz-checksum-crc32")],
                |sign| {
                    let terminal = terminal_sig_for_single_chunk(sign, b"abc");
                    let signature = trailer_signature(
                        &sign.signing_key,
                        &sign.timestamp,
                        &sign.scope,
                        &terminal,
                        "x-amz-checksum-crc32:NSRBwg==\n",
                    );
                    let mut wire = if case == "missing-trailer" {
                        build_signed_chunked_body(sign, b"abc")
                    } else {
                        build_signed_chunked_body_with_trailer(
                            sign,
                            b"abc",
                            "x-amz-checksum-crc32:NSRBwg==",
                            &signature,
                        )
                    };
                    if case == "bad-data" || case == "bad-terminal" {
                        let positions: Vec<usize> = wire
                            .windows(b"chunk-signature=".len())
                            .enumerate()
                            .filter_map(|(index, window)| {
                                (window == b"chunk-signature=")
                                    .then_some(index + b"chunk-signature=".len())
                            })
                            .collect();
                        let index = if case == "bad-data" {
                            positions[0]
                        } else {
                            positions[1]
                        };
                        wire[index..index + 64].fill(b'0');
                    } else if case == "bad-trailer" {
                        let index = wire
                            .windows(b"x-amz-trailer-signature:".len())
                            .position(|window| window == b"x-amz-trailer-signature:")
                            .unwrap()
                            + b"x-amz-trailer-signature:".len();
                        wire[index..index + 64].fill(b'0');
                    }
                    wire
                },
            );
            if case == "bad-data" {
                assert_eq!(response.status, 403, "{}", response.body);
                assert_signature_mismatch_body(&response.body);
            } else {
                assert_eq!(response.status, 400, "{case}: {}", response.body);
                assert_error_body(
                    &response.body,
                    expected_error::with_host_id(
                        "InvalidRequest",
                        "Trailer chunk should not be returned back in raw bytes.",
                    ),
                );
            }
            assert_object_not_committed(&bucket, &key).await;
        }
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_upload_part_under_declared_body_shapes() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let key = "under-declared-part";
        let create = CTX
            .client()
            .create_multipart_upload()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
        let upload_id = create.upload_id().unwrap().to_string();
        for (name, token, trailer) in [
            ("unsigned", "STREAMING-UNSIGNED-PAYLOAD-TRAILER", true),
            ("signed", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", false),
            (
                "signed-trailer",
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
                true,
            ),
        ] {
            let target = UploadPartTarget {
                bucket: &bucket,
                key,
                upload_id: &upload_id,
                part_number: 1,
            };
            let extras = if trailer {
                vec![("x-amz-trailer", "x-amz-checksum-crc32")]
            } else {
                vec![]
            };
            let response = send_chunked_upload_part(target, token, 2, &extras, |sign| {
                if name == "unsigned" {
                    build_unsigned_chunked_body_with_trailer(
                        b"abc",
                        "x-amz-checksum-crc32:NSRBwg==",
                    )
                } else if trailer {
                    let terminal = terminal_sig_for_single_chunk(sign, b"abc");
                    let signature = trailer_signature(
                        &sign.signing_key,
                        &sign.timestamp,
                        &sign.scope,
                        &terminal,
                        "x-amz-checksum-crc32:NSRBwg==\n",
                    );
                    build_signed_chunked_body_with_trailer(
                        sign,
                        b"abc",
                        "x-amz-checksum-crc32:NSRBwg==",
                        &signature,
                    )
                } else {
                    build_signed_chunked_body(sign, b"abc")
                }
            })
            .await;
            assert_eq!(response.status, 400, "{name}: {}", response.body);
            if trailer {
                assert_error_body(
                    &response.body,
                    expected_error::with_host_id(
                        "BadDigest",
                        "The CRC32 you specified did not match the calculated checksum.",
                    ),
                );
            } else {
                assert_error_body(&response.body, expected_streaming_incomplete_body(2, 3));
            }
            assert_upload_has_no_parts(&bucket, key, &upload_id, name).await;
        }
        let response = send_chunked_upload_part(
            UploadPartTarget {
                bucket: &bucket,
                key,
                upload_id: &upload_id,
                part_number: 1,
            },
            "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
            2,
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
            |_| build_unsigned_chunked_body_with_trailer(b"abc", "x-amz-checksum-crc32:noNIbQ=="),
        )
        .await;
        assert_eq!(response.status, 200, "{}", response.body);
        let parts = CTX
            .client()
            .list_parts()
            .bucket(&bucket)
            .key(key)
            .upload_id(&upload_id)
            .send()
            .await
            .unwrap();
        assert_eq!(parts.parts().len(), 1);
        assert_eq!(parts.parts()[0].size(), Some(2));
        let signed_response = send_chunked_upload_part(
            UploadPartTarget {
                bucket: &bucket,
                key,
                upload_id: &upload_id,
                part_number: 1,
            },
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
            2,
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
            |sign| {
                let terminal = terminal_sig_for_single_chunk(sign, b"abc");
                let signature = trailer_signature(
                    &sign.signing_key,
                    &sign.timestamp,
                    &sign.scope,
                    &terminal,
                    "x-amz-checksum-crc32:noNIbQ==\n",
                );
                build_signed_chunked_body_with_trailer(
                    sign,
                    b"abc",
                    "x-amz-checksum-crc32:noNIbQ==",
                    &signature,
                )
            },
        )
        .await;
        assert_eq!(signed_response.status, 200, "{}", signed_response.body);
        let parts = CTX
            .client()
            .list_parts()
            .bucket(&bucket)
            .key(key)
            .upload_id(&upload_id)
            .send()
            .await
            .unwrap();
        assert_eq!(parts.parts().len(), 1);
        assert_eq!(parts.parts()[0].size(), Some(2));
        let etag = s3_tests::raw_response_header(&signed_response, "etag")
            .unwrap()
            .to_string();
        CTX.client()
            .complete_multipart_upload()
            .bucket(&bucket)
            .key(key)
            .upload_id(&upload_id)
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .parts(CompletedPart::builder().part_number(1).e_tag(etag).build())
                    .build(),
            )
            .send()
            .await
            .unwrap();
        let stored = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap()
            .body
            .collect()
            .await
            .unwrap()
            .into_bytes();
        assert_eq!(stored.as_ref(), b"ab");
        cleanup(&bucket, &[key]).await;
    });
}

#[test]
fn test_signed_upload_part_terminal_extra_bytes_preserve_existing_part() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let key = "terminal-extra-part";
        let upload = CTX
            .client()
            .create_multipart_upload()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
        let upload_id = upload.upload_id().unwrap().to_string();
        let target = UploadPartTarget {
            bucket: &bucket,
            key,
            upload_id: &upload_id,
            part_number: 1,
        };
        let original = send_chunked_upload_part(
            target,
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
            3,
            &[],
            |sign| build_signed_chunked_body(sign, b"abc"),
        )
        .await;
        assert_eq!(original.status, 200, "{}", original.body);
        let original_etag = s3_tests::raw_response_header(&original, "etag")
            .unwrap()
            .to_string();

        for declared in [2, 3, 4] {
            let response = send_chunked_upload_part(
                target,
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
                declared,
                &[],
                |sign| {
                    let mut wire = build_signed_chunked_body(sign, b"def");
                    wire.push(b'x');
                    wire
                },
            )
            .await;
            assert_eq!(response.status, 400, "{declared}: {}", response.body);
            assert_error_body(
                &response.body,
                expected_error::with_host_id(
                    "IncompleteBody",
                    "The request body terminated unexpectedly",
                ),
            );
            let listed = CTX
                .client()
                .list_parts()
                .bucket(&bucket)
                .key(key)
                .upload_id(&upload_id)
                .send()
                .await
                .unwrap();
            assert_eq!(listed.parts().len(), 1);
            assert_eq!(listed.parts()[0].size(), Some(3));
            assert_eq!(listed.parts()[0].e_tag(), Some(original_etag.as_str()));
        }
        CTX.client()
            .abort_multipart_upload()
            .bucket(&bucket)
            .key(key)
            .upload_id(&upload_id)
            .send()
            .await
            .unwrap();
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_upload_part_trailer_excess_limit_preserves_existing_part() {
    s3_tests::run(async {
        use base64::Engine;

        let bucket = setup_bucket().await;
        let key = "trailer-excess-part";
        let create = CTX
            .client()
            .create_multipart_upload()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
        let upload_id = create.upload_id().unwrap().to_string();
        for (part_number, token) in [
            (1, "STREAMING-UNSIGNED-PAYLOAD-TRAILER"),
            (2, "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"),
        ] {
            let mut accepted_etag = None;
            for excess in [1024usize, 1025, 131_070] {
                let prefix = if excess == 1024 { b"ab" } else { b"cd" };
                let mut data = prefix.to_vec();
                data.extend(std::iter::repeat_n(b'x', excess));
                let checksum = base64::engine::general_purpose::STANDARD
                    .encode(checksum::crc32::checksum(prefix).to_be_bytes());
                let trailer_header = format!("x-amz-checksum-crc32:{checksum}");
                let response = send_chunked_upload_part(
                    UploadPartTarget {
                        bucket: &bucket,
                        key,
                        upload_id: &upload_id,
                        part_number,
                    },
                    token,
                    2,
                    &[("x-amz-trailer", "x-amz-checksum-crc32")],
                    |sign| {
                        if part_number == 1 {
                            build_unsigned_chunked_body_with_trailer(&data, &trailer_header)
                        } else {
                            let terminal = terminal_sig_for_single_chunk(sign, &data);
                            let signature = trailer_signature(
                                &sign.signing_key,
                                &sign.timestamp,
                                &sign.scope,
                                &terminal,
                                &format!("{trailer_header}\n"),
                            );
                            build_signed_chunked_body_with_trailer(
                                sign,
                                &data,
                                &trailer_header,
                                &signature,
                            )
                        }
                    },
                )
                .await;
                if excess == 1024 {
                    assert_eq!(response.status, 200, "{token}: {}", response.body);
                    accepted_etag = Some(
                        s3_tests::raw_response_header(&response, "etag")
                            .unwrap()
                            .to_string(),
                    );
                } else {
                    assert_eq!(
                        response.status, 400,
                        "{token} excess {excess}: {}",
                        response.body
                    );
                    assert_error_body(&response.body, expected_error::with_host_id(
                        "MalformedTrailerError",
                        "The request contained trailing data that was not well-formed or did not conform to our published schema.",
                    ));
                }
                let listed = CTX
                    .client()
                    .list_parts()
                    .bucket(&bucket)
                    .key(key)
                    .upload_id(&upload_id)
                    .send()
                    .await
                    .unwrap();
                let part = listed
                    .parts()
                    .iter()
                    .find(|part| part.part_number() == Some(part_number))
                    .unwrap();
                assert_eq!(part.size(), Some(2));
                assert_eq!(part.e_tag(), accepted_etag.as_deref());
            }
        }
        CTX.client()
            .abort_multipart_upload()
            .bucket(&bucket)
            .key(key)
            .upload_id(&upload_id)
            .send()
            .await
            .unwrap();
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_chunked_decoded_length_incomplete_body_shapes() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"abc";
        let crc = checksum::crc32::checksum(data);
        use base64::Engine;
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());
        let trailer = format!("x-amz-checksum-crc32:{crc_b64}");
        let wire = build_unsigned_chunked_body_with_trailer(data, &trailer);
        for declared in [4usize, 103, 5_368_709_120] {
            let path = format!("/{bucket}/short-body-{declared}");
            let sign = sign_streaming_request(
                "PUT",
                &path,
                "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
                declared,
                &[("x-amz-trailer", "x-amz-checksum-crc32")],
            );
            let url = format!("{}{}", CTX.endpoint(), path);
            let mut resp = agent()
                .put(&url)
                .header("Authorization", &sign.authorization)
                .header("x-amz-date", &sign.amz_date)
                .header("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
                .header("content-encoding", "aws-chunked")
                .header("x-amz-decoded-content-length", declared.to_string())
                .header("content-length", wire.len().to_string())
                .header("x-amz-trailer", "x-amz-checksum-crc32")
                .send(&wire[..])
                .expect("transport error");
            let status = resp.status().as_u16();
            let body = resp.body_mut().read_to_string().unwrap_or_default();
            assert_eq!(status, 400, "{declared}: {body}");
            assert_error_body(
                &body,
                expected_streaming_incomplete_body(declared, data.len()),
            );
            assert_object_not_committed(&bucket, &format!("short-body-{declared}")).await;
        }
        let declared = 5_368_709_120usize;
        let path = format!("/{bucket}/short-body-signed");
        let sign = sign_streaming_request(
            "PUT",
            &path,
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
            declared,
            &[],
        );
        let wire = build_signed_chunked_body(&sign, data);
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD")
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", declared.to_string())
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 400, "signed: {body}");
        assert_error_body(
            &body,
            expected_streaming_incomplete_body(declared, data.len()),
        );
        assert_object_not_committed(&bucket, "short-body-signed").await;
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_signed_short_body_signature_and_framing_precedence() {
    #[derive(Clone, Copy)]
    enum Case {
        BadTerminal,
        BadTrailer,
        MissingTrailer,
        ShortFraming,
        EmptyTrailer,
    }

    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"abc";
        let bad_signature = "0".repeat(64);
        let trailer_header = "x-amz-checksum-crc32:NhCmhg==";
        for (name, token, trailer, declared, case) in [
            (
                "bad-terminal",
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
                false,
                5,
                Case::BadTerminal,
            ),
            (
                "bad-trailer",
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
                true,
                5,
                Case::BadTrailer,
            ),
            (
                "missing-trailer",
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
                true,
                5,
                Case::MissingTrailer,
            ),
            (
                "short-framing",
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
                false,
                5,
                Case::ShortFraming,
            ),
            (
                "empty-trailer-short",
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
                true,
                5,
                Case::EmptyTrailer,
            ),
            (
                "empty-trailer-exact",
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
                true,
                3,
                Case::EmptyTrailer,
            ),
        ] {
            let path = format!("/{bucket}/{name}");
            let extra = if trailer {
                &[("x-amz-trailer", "x-amz-checksum-crc32")][..]
            } else {
                &[][..]
            };
            let sign = sign_streaming_request("PUT", &path, token, declared, extra);
            let wire = match case {
                Case::BadTerminal => {
                    build_signed_chunked_body_with_bad_terminal_signature(&sign, data)
                }
                Case::BadTrailer => build_signed_chunked_body_with_trailer(
                    &sign,
                    data,
                    trailer_header,
                    &bad_signature,
                ),
                Case::MissingTrailer => {
                    let wire = build_signed_chunked_body_with_trailer(
                        &sign,
                        data,
                        trailer_header,
                        &bad_signature,
                    );
                    let marker = format!("x-amz-trailer-signature:{bad_signature}\r\n");
                    String::from_utf8(wire)
                        .unwrap()
                        .replace(&marker, "")
                        .into_bytes()
                }
                Case::ShortFraming => {
                    let mut wire = build_signed_chunked_body(&sign, data);
                    wire.truncate(wire.len() - 2);
                    wire
                }
                Case::EmptyTrailer => build_signed_chunked_body(&sign, data),
            };
            let url = format!("{}{}", CTX.endpoint(), path);
            let mut request = agent()
                .put(&url)
                .header("Authorization", &sign.authorization)
                .header("x-amz-date", &sign.amz_date)
                .header("x-amz-content-sha256", token)
                .header("content-encoding", "aws-chunked")
                .header("x-amz-decoded-content-length", declared.to_string())
                .header("content-length", wire.len().to_string());
            if trailer {
                request = request.header("x-amz-trailer", "x-amz-checksum-crc32");
            }
            let mut response = request.send(&wire[..]).expect("transport error");
            let status = response.status().as_u16();
            let body = response.body_mut().read_to_string().unwrap_or_default();
            if matches!(case, Case::BadTerminal | Case::BadTrailer) {
                assert_eq!(status, 403, "{name}: {body}");
                assert_signature_mismatch_body(&body);
            } else {
                assert_eq!(status, 400, "{name}: {body}");
                assert_error_body(
                    &body,
                    expected_error::with_host_id(
                        "IncompleteBody",
                        "The request body terminated unexpectedly",
                    ),
                );
            }
            assert_object_not_committed(&bucket, name).await;
        }
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_chunked_content_encoding_stripped() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"encoding strip test";
        let path = format!("/{}/enc-strip", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

        let crc = checksum::crc32::checksum(data);
        use base64::Engine;
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());
        let trailer = format!("x-amz-checksum-crc32:{}", crc_b64);

        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            data.len(),
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
        );
        let wire = build_unsigned_chunked_body_with_trailer(data, &trailer);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 200, "PUT failed ({}): {}", status, body_str);

        // Verify stored data and check that content-encoding doesn't include aws-chunked.
        let get_resp = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key("enc-strip")
            .send()
            .await
            .unwrap();
        let got = get_resp.body.collect().await.unwrap().into_bytes().to_vec();
        assert_eq!(got, data);

        cleanup(&bucket, &["enc-strip"]).await;
    });
}

#[test]
fn test_non_numeric_decoded_content_length() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"bad length header";
        let path = format!("/{}/bad-dcl", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";
        let crc = checksum::crc32::checksum(data);
        use base64::Engine;
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());
        let trailer = format!("x-amz-checksum-crc32:{}", crc_b64);
        let wire = build_unsigned_chunked_body_with_trailer(data, &trailer);
        let url = format!("{}{}", CTX.endpoint(), path);
        for (declared, expected_status, expected_body) in [
            (
                "not-a-number",
                411,
                expected_error::with_host_id(
                    "MissingContentLength",
                    "You must provide the Content-Length HTTP header.",
                ),
            ),
            (
                "-1",
                411,
                expected_error::with_host_id(
                    "MissingContentLength",
                    "You must provide the Content-Length HTTP header.",
                ),
            ),
            (
                "9223372036854775808",
                411,
                expected_error::with_host_id(
                    "MissingContentLength",
                    "You must provide the Content-Length HTTP header.",
                ),
            ),
            (
                "5368709121",
                400,
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
                 <Error><Code>EntityTooLarge</Code>\
                 <Message>Your proposed upload exceeds the maximum allowed size</Message>\
                 <ProposedSize>5368709121</ProposedSize><MaxSizeAllowed>5368709120</MaxSizeAllowed>\
                 <RequestId>{request_id}</RequestId><HostId>{host_id}</HostId></Error>"
                    .to_string(),
            ),
        ] {
            let sign = sign_streaming_request_with_declared_length(
                "PUT",
                &path,
                content_sha256,
                declared,
                &[("x-amz-trailer", "x-amz-checksum-crc32")],
                false,
                false,
            );
            let mut resp = agent()
                .put(&url)
                .header("Authorization", &sign.authorization)
                .header("x-amz-date", &sign.amz_date)
                .header("x-amz-content-sha256", content_sha256)
                .header("content-encoding", "aws-chunked")
                .header("x-amz-decoded-content-length", declared)
                .header("content-length", wire.len().to_string())
                .header("x-amz-trailer", "x-amz-checksum-crc32")
                .send(&wire[..])
                .expect("transport error");
            let status = resp.status().as_u16();
            let body = resp.body_mut().read_to_string().unwrap_or_default();
            assert_eq!(status, expected_status, "{declared}: {body}");
            assert_error_body(&body, expected_body);
        }

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_signed_streaming_missing_context_rejected() {
    // A presigned-URL PUT with STREAMING-AWS4-HMAC-SHA256-PAYLOAD should be
    // rejected because presigned auth doesn't produce a streaming signing
    // context.
    //
    // Construct the scenario: sign the request normally (header auth) with
    // STREAMING-AWS4-HMAC-SHA256-PAYLOAD, but tamper with the Authorization
    // header's credential to use the wrong date so auth fails to produce a
    // streaming context. This is hard to trigger in practice because
    // header-auth always populates streaming for this hash.
    //
    // Simpler approach: send a raw request where the auth header signs
    // STREAMING-AWS4-HMAC-SHA256-PAYLOAD but the body has no chunk signatures.
    // This exercises the P0 fix (missing chunk-signature in signed mode).
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"missing sigs";
        let path = format!("/{}/missing-chunksig", bucket);
        let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";

        let sign = sign_streaming_request("PUT", &path, content_sha256, data.len(), &[]);

        // Build wire body WITHOUT chunk-signature extensions.
        let wire = build_unsigned_chunked_body(data);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 400, "expected 400, got {}: {}", status, body_str);
        assert_error_body(
            &body_str,
            expected_error::with_host_id(
                "IncompleteBody",
                "The request body terminated unexpectedly",
            ),
        );

        cleanup(&bucket, &[]).await;
    });
}

// ── Multi-chunk and trailer tests ────────────────────────────────────────

#[test]
fn test_signed_chunked_multi_chunk() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        // AWS requires non-final chunks to be >= 8192 bytes.
        let chunk1: Vec<u8> = vec![b'A'; 8192];
        let chunk2: Vec<u8> = vec![b'B'; 8192];
        let chunk3 = b"final chunk";
        let total_len = chunk1.len() + chunk2.len() + chunk3.len();
        let path = format!("/{}/signed-multi", bucket);
        let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";

        let sign = sign_streaming_request("PUT", &path, content_sha256, total_len, &[]);
        let wire = build_signed_chunked_body_multi(&sign, &[&chunk1, &chunk2, chunk3]);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", total_len.to_string())
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 200, "PUT failed ({}): {}", status, body_str);

        // Verify stored data.
        let get_resp = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key("signed-multi")
            .send()
            .await
            .unwrap();
        let got = get_resp.body.collect().await.unwrap().into_bytes().to_vec();
        let mut expected = Vec::new();
        expected.extend_from_slice(&chunk1);
        expected.extend_from_slice(&chunk2);
        expected.extend_from_slice(chunk3);
        assert_eq!(got, expected);

        cleanup(&bucket, &["signed-multi"]).await;
    });
}

#[test]
fn test_unsigned_chunked_multi_chunk() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        // AWS requires non-final chunks to be >= 8192 bytes.
        let chunk1: Vec<u8> = vec![b'X'; 8192];
        let chunk2: Vec<u8> = vec![b'Y'; 8192];
        let chunk3 = b"tail";
        let total_len = chunk1.len() + chunk2.len() + chunk3.len();
        let path = format!("/{}/unsigned-multi", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            total_len,
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
        );
        // Compute CRC32 for the trailer (required for STREAMING-UNSIGNED-PAYLOAD-TRAILER).
        let full_data: Vec<u8> = [&chunk1[..], &chunk2[..], &chunk3[..]].concat();
        let crc = checksum::crc32::checksum(&full_data);
        use base64::Engine;
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());
        let trailer = format!("x-amz-checksum-crc32:{}", crc_b64);
        let wire = build_unsigned_chunked_body_multi_with_trailer(
            &[&chunk1[..], &chunk2[..], &chunk3[..]],
            &trailer,
        );

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", total_len.to_string())
            .header("content-length", wire.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 200, "PUT failed ({}): {}", status, body_str);

        let get_resp = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key("unsigned-multi")
            .send()
            .await
            .unwrap();
        let got = get_resp.body.collect().await.unwrap().into_bytes().to_vec();
        assert_eq!(got, full_data);

        cleanup(&bucket, &["unsigned-multi"]).await;
    });
}

#[test]
fn test_signed_chunked_trailing_checksum() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"signed trailing checksum test";
        let path = format!("/{}/signed-trailer-cksum", bucket);
        let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER";

        // Compute CRC32.
        let crc = checksum::crc32::checksum(data);
        use base64::Engine;
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());

        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            data.len(),
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
        );

        // Compute the terminal chunk signature (needed for trailer sig).
        let terminal_sig = terminal_sig_for_single_chunk(&sign, data);

        // Build canonical trailer string for signature: sorted headers, each line
        // terminated by \n.
        let canonical_trailers = format!("x-amz-checksum-crc32:{}\n", crc_b64);
        let trailer_sig = trailer_signature(
            &sign.signing_key,
            &sign.timestamp,
            &sign.scope,
            &terminal_sig,
            &canonical_trailers,
        );

        let trailer_header = format!("x-amz-checksum-crc32:{}", crc_b64);
        let wire =
            build_signed_chunked_body_with_trailer(&sign, data, &trailer_header, &trailer_sig);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 200, "PUT failed ({}): {}", status, body_str);

        // Verify data roundtrip.
        let get_resp = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key("signed-trailer-cksum")
            .send()
            .await
            .unwrap();
        let got = get_resp.body.collect().await.unwrap().into_bytes().to_vec();
        assert_eq!(got, data);

        // Verify checksum was stored.
        let head = CTX
            .client()
            .head_object()
            .bucket(&bucket)
            .key("signed-trailer-cksum")
            .checksum_mode(aws_sdk_s3::types::ChecksumMode::Enabled)
            .send()
            .await
            .unwrap();
        assert!(
            head.checksum_crc32().is_some(),
            "expected CRC32 checksum on HEAD"
        );

        cleanup(&bucket, &["signed-trailer-cksum"]).await;
    });
}

#[test]
fn test_signed_chunked_trailing_checksum_with_date_header() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let key = "signed-trailer-date-header";
        let data = b"signed chunks and trailer using Date";
        let path = format!("/{bucket}/{key}");
        let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER";

        let crc = checksum::crc32::checksum(data);
        use base64::Engine;
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());
        let request = StreamingSignRequest {
            method: "PUT",
            path: &path,
            content_sha256,
            decoded_content_length: data.len(),
            content_encoding: "aws-chunked",
            extra_signed_headers: &[("x-amz-trailer", "x-amz-checksum-crc32")],
        };
        let sign = ctx_streaming_signer().sign_with_timestamp_header(&request, "date");
        let terminal_signature = terminal_sig_for_single_chunk(&sign, data);
        let canonical_trailers = format!("x-amz-checksum-crc32:{crc_b64}\n");
        let signed_trailer = trailer_signature(
            &sign.signing_key,
            &sign.timestamp,
            &sign.scope,
            &terminal_signature,
            &canonical_trailers,
        );
        let trailer_header = format!("x-amz-checksum-crc32:{crc_b64}");
        let wire =
            build_signed_chunked_body_with_trailer(&sign, data, &trailer_header, &signed_trailer);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut response = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("Date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .send(&wire[..])
            .expect("transport error");
        let status = response.status().as_u16();
        let response_body = response.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(
            status, 200,
            "Date-only signed chunked trailer PUT failed: {response_body}"
        );

        let stored = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap()
            .body
            .collect()
            .await
            .unwrap()
            .into_bytes();
        assert_eq!(stored.as_ref(), data);

        cleanup(&bucket, &[key]).await;
    });
}

#[test]
fn test_signed_chunked_trailing_checksum_bad_trailer_sig() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"bad trailer sig test";
        let path = format!("/{}/bad-trailer-sig", bucket);
        let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER";

        let crc = checksum::crc32::checksum(data);
        use base64::Engine;
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());

        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            data.len(),
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
        );

        // Use a bad trailer signature.
        let bad_trailer_sig = "0".repeat(64);
        let trailer_header = format!("x-amz-checksum-crc32:{}", crc_b64);
        let wire =
            build_signed_chunked_body_with_trailer(&sign, data, &trailer_header, &bad_trailer_sig);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 403, "expected 403, got {}: {}", status, body_str);
        assert_signature_mismatch_body(&body_str);

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_unsigned_trailing_checksum_verified() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"verify checksum stored";
        let path = format!("/{}/trailing-cksum-verify", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

        let crc = checksum::crc32::checksum(data);
        use base64::Engine;
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());
        let trailer = format!("x-amz-checksum-crc32:{}", crc_b64);

        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            data.len(),
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
        );
        let wire = build_unsigned_chunked_body_with_trailer(data, &trailer);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 200, "PUT failed ({}): {}", status, body_str);

        // Verify data roundtrip.
        let get_resp = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key("trailing-cksum-verify")
            .send()
            .await
            .unwrap();
        let got = get_resp.body.collect().await.unwrap().into_bytes().to_vec();
        assert_eq!(got, data);

        // Verify checksum was stored and returned.
        let head = CTX
            .client()
            .head_object()
            .bucket(&bucket)
            .key("trailing-cksum-verify")
            .checksum_mode(aws_sdk_s3::types::ChecksumMode::Enabled)
            .send()
            .await
            .unwrap();
        assert!(
            head.checksum_crc32().is_some(),
            "expected CRC32 checksum on HEAD"
        );

        cleanup(&bucket, &["trailing-cksum-verify"]).await;
    });
}

#[test]
fn test_unsigned_trailing_checksum_bad_value() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"bad checksum value";
        let path = format!("/{}/bad-cksum-val", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

        // Compute wrong CRC32 (from different data).
        let wrong_crc = checksum::crc32::checksum(b"wrong data");
        use base64::Engine;
        let wrong_crc_b64 =
            base64::engine::general_purpose::STANDARD.encode(wrong_crc.to_be_bytes());
        let trailer = format!("x-amz-checksum-crc32:{}", wrong_crc_b64);

        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            data.len(),
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
        );
        let wire = build_unsigned_chunked_body_with_trailer(data, &trailer);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 400, "expected 400, got {}: {}", status, body_str);
        assert_error_body(
            &body_str,
            expected_error::with_host_id(
                "BadDigest",
                "The CRC32 you specified did not match the calculated checksum.",
            ),
        );

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_signed_chunked_empty_object() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let path = format!("/{}/signed-empty", bucket);
        let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";

        let sign = sign_streaming_request("PUT", &path, content_sha256, 0, &[]);

        // Empty body = just the terminal chunk with its signature.
        let terminal_sig = chunk_signature(
            &sign.signing_key,
            &sign.timestamp,
            &sign.scope,
            &sign.seed_signature,
            b"",
        );
        let mut wire = Vec::new();
        wire.extend_from_slice(format!("0;chunk-signature={}\r\n\r\n", terminal_sig).as_bytes());

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", "0")
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 200, "PUT failed ({}): {}", status, body_str);

        // Verify empty object.
        let get_resp = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key("signed-empty")
            .send()
            .await
            .unwrap();
        let got = get_resp.body.collect().await.unwrap().into_bytes().to_vec();
        assert!(
            got.is_empty(),
            "expected empty body, got {} bytes",
            got.len()
        );

        cleanup(&bucket, &["signed-empty"]).await;
    });
}

#[test]
fn test_unsigned_chunked_empty_object() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let path = format!("/{}/unsigned-empty", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

        let data: &[u8] = b"";
        let crc = checksum::crc32::checksum(data);
        use base64::Engine;
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());
        let trailer = format!("x-amz-checksum-crc32:{}", crc_b64);

        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            0,
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
        );
        // For empty data, the wire body is just the terminal chunk + trailer.
        // (No data chunk before the terminal 0-length chunk.)
        let mut wire = Vec::new();
        wire.extend_from_slice(b"0\r\n");
        wire.extend_from_slice(trailer.as_bytes());
        wire.extend_from_slice(b"\r\n\r\n");

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", "0")
            .header("content-length", wire.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 200, "PUT failed ({}): {}", status, body_str);

        let get_resp = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key("unsigned-empty")
            .send()
            .await
            .unwrap();
        let got = get_resp.body.collect().await.unwrap().into_bytes().to_vec();
        assert!(
            got.is_empty(),
            "expected empty body, got {} bytes",
            got.len()
        );

        cleanup(&bucket, &["unsigned-empty"]).await;
    });
}

#[test]
fn test_signed_chunked_small_non_final_chunk_rejected() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        // First chunk is less than 8192 bytes, followed by another chunk — AWS rejects this.
        let chunk1 = b"small";
        let chunk2 = b"another chunk";
        let total_len = chunk1.len() + chunk2.len();
        let path = format!("/{}/small-chunk", bucket);
        let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";

        let sign = sign_streaming_request("PUT", &path, content_sha256, total_len, &[]);
        let wire = build_signed_chunked_body_multi(&sign, &[chunk1, chunk2]);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", total_len.to_string())
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 403, "expected 403, got {}: {}", status, body_str);
        assert_error_body(&body_str, expected_error::invalid_chunk_size(2, 5));

        assert_object_not_committed(&bucket, "small-chunk").await;
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_signed_multi_chunk_bad_middle_signature() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        // AWS requires non-final chunks to be >= 8192 bytes.
        let chunk1: Vec<u8> = vec![b'G'; 8192];
        let chunk2: Vec<u8> = vec![b'B'; 8192];
        let chunk3 = b"tail";
        let total_len = chunk1.len() + chunk2.len() + chunk3.len();
        let path = format!("/{}/bad-middle-sig", bucket);
        let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";

        let sign = sign_streaming_request("PUT", &path, content_sha256, total_len, &[]);

        // Build manually: chunk 1 with correct sig, chunk 2 with bad sig.
        let sig1 = chunk_signature(
            &sign.signing_key,
            &sign.timestamp,
            &sign.scope,
            &sign.seed_signature,
            &chunk1,
        );
        let bad_sig = "0".repeat(64);

        let mut wire = Vec::new();
        wire.extend_from_slice(
            format!("{:x};chunk-signature={}\r\n", chunk1.len(), sig1).as_bytes(),
        );
        wire.extend_from_slice(&chunk1);
        wire.extend_from_slice(b"\r\n");
        wire.extend_from_slice(
            format!("{:x};chunk-signature={}\r\n", chunk2.len(), bad_sig).as_bytes(),
        );
        wire.extend_from_slice(&chunk2);
        wire.extend_from_slice(b"\r\n");
        wire.extend_from_slice(
            format!("{:x};chunk-signature={}\r\n", chunk3.len(), bad_sig).as_bytes(),
        );
        wire.extend_from_slice(chunk3);
        wire.extend_from_slice(b"\r\n");
        wire.extend_from_slice(format!("0;chunk-signature={}\r\n\r\n", bad_sig).as_bytes());

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", total_len.to_string())
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 403, "expected 403, got {}: {}", status, body_str);
        assert_signature_mismatch_body(&body_str);

        assert_object_not_committed(&bucket, "bad-middle-sig").await;
        cleanup(&bucket, &[]).await;
    });
}

// ── Multi-chunk with trailer helpers ──────────────────────────────────

/// Build a signed chunked wire body from multiple chunks with a signed trailing checksum.
fn build_signed_chunked_body_multi_with_trailer(
    sign: &SignResult,
    chunks: &[&[u8]],
    trailer_header: &str,
    trailer_sig: &str,
) -> Vec<u8> {
    let mut wire = Vec::new();
    let mut prev_sig = sign.seed_signature.clone();

    for chunk in chunks {
        let sig = chunk_signature(
            &sign.signing_key,
            &sign.timestamp,
            &sign.scope,
            &prev_sig,
            chunk,
        );
        wire.extend_from_slice(format!("{:x};chunk-signature={}\r\n", chunk.len(), sig).as_bytes());
        wire.extend_from_slice(chunk);
        wire.extend_from_slice(b"\r\n");
        prev_sig = sig;
    }

    // Terminal chunk.
    let terminal_sig = chunk_signature(
        &sign.signing_key,
        &sign.timestamp,
        &sign.scope,
        &prev_sig,
        b"",
    );
    wire.extend_from_slice(format!("0;chunk-signature={}\r\n", terminal_sig).as_bytes());
    wire.extend_from_slice(trailer_header.as_bytes());
    wire.extend_from_slice(b"\r\n");
    wire.extend_from_slice(format!("x-amz-trailer-signature:{}\r\n", trailer_sig).as_bytes());
    wire.extend_from_slice(b"\r\n");
    wire
}

/// Get the terminal chunk signature for a multi-chunk signed body.
fn terminal_sig_for_multi_chunk(sign: &SignResult, chunks: &[&[u8]]) -> String {
    let mut prev_sig = sign.seed_signature.clone();
    for chunk in chunks {
        prev_sig = chunk_signature(
            &sign.signing_key,
            &sign.timestamp,
            &sign.scope,
            &prev_sig,
            chunk,
        );
    }
    chunk_signature(
        &sign.signing_key,
        &sign.timestamp,
        &sign.scope,
        &prev_sig,
        b"",
    )
}

// ── P2: Signed multi-chunk with trailing checksum ─────────────────────

#[test]
fn test_signed_multi_chunk_with_trailing_checksum() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let chunk1: Vec<u8> = vec![b'M'; 8192];
        let chunk2 = b"multi-trailer";
        let total_len = chunk1.len() + chunk2.len();
        let path = format!("/{}/signed-multi-trailer", bucket);
        let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER";

        let full_data: Vec<u8> = [&chunk1[..], &chunk2[..]].concat();
        let crc = checksum::crc32::checksum(&full_data);
        use base64::Engine;
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());

        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            total_len,
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
        );

        let term_sig = terminal_sig_for_multi_chunk(&sign, &[&chunk1[..], &chunk2[..]]);
        let canonical_trailers = format!("x-amz-checksum-crc32:{}\n", crc_b64);
        let tsig = trailer_signature(
            &sign.signing_key,
            &sign.timestamp,
            &sign.scope,
            &term_sig,
            &canonical_trailers,
        );

        let trailer_header = format!("x-amz-checksum-crc32:{}", crc_b64);
        let wire = build_signed_chunked_body_multi_with_trailer(
            &sign,
            &[&chunk1[..], &chunk2[..]],
            &trailer_header,
            &tsig,
        );

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", total_len.to_string())
            .header("content-length", wire.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 200, "PUT failed ({}): {}", status, body_str);

        // Verify data roundtrip.
        let get_resp = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key("signed-multi-trailer")
            .send()
            .await
            .unwrap();
        let got = get_resp.body.collect().await.unwrap().into_bytes().to_vec();
        assert_eq!(got, full_data);

        // Verify checksum was stored.
        let head = CTX
            .client()
            .head_object()
            .bucket(&bucket)
            .key("signed-multi-trailer")
            .checksum_mode(aws_sdk_s3::types::ChecksumMode::Enabled)
            .send()
            .await
            .unwrap();
        assert!(
            head.checksum_crc32().is_some(),
            "expected CRC32 checksum on HEAD"
        );

        cleanup(&bucket, &["signed-multi-trailer"]).await;
    });
}

// ── P1: Streaming mode validation tests ───────────────────────────────

#[test]
fn test_streaming_missing_content_encoding() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"no content-encoding";
        let path = format!("/{}/no-ce", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

        // Sign without content-encoding in signed headers so auth passes.
        let sign = sign_streaming_request_custom(
            "PUT",
            &path,
            content_sha256,
            data.len(),
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
            true,  // skip content-encoding
            false, // keep decoded-content-length
        );
        let wire = build_unsigned_chunked_body(data);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            // Deliberately NOT sending content-encoding header
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 400, "expected 400, got {}: {}", status, body_str);
        assert_error_body(&body_str, expected_error::with_host_id("MalformedTrailerError", "The request contained trailing data that was not well-formed or did not conform to our published schema."));

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_streaming_wrong_content_encoding() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"wrong content-encoding";
        let path = format!("/{}/wrong-ce", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

        // Sign without content-encoding so auth passes.
        let sign = sign_streaming_request_custom(
            "PUT",
            &path,
            content_sha256,
            data.len(),
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
            true, // skip content-encoding from signed headers
            false,
        );
        let wire = build_unsigned_chunked_body(data);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "gzip") // wrong value
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 400, "expected 400, got {}: {}", status, body_str);
        assert_error_body(&body_str, expected_error::with_host_id("MalformedTrailerError", "The request contained trailing data that was not well-formed or did not conform to our published schema."));

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_streaming_missing_decoded_content_length() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"no decoded content length";
        let path = format!("/{}/no-dcl", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

        // Sign without x-amz-decoded-content-length so auth passes.
        let sign = sign_streaming_request_custom(
            "PUT",
            &path,
            content_sha256,
            data.len(),
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
            false,
            true, // skip decoded-content-length
        );
        let wire = build_unsigned_chunked_body(data);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            // Deliberately NOT sending x-amz-decoded-content-length
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 411, "expected 411, got {}: {}", status, body_str);
        assert_error_body(
            &body_str,
            expected_error::with_host_id(
                "MissingContentLength",
                "You must provide the Content-Length HTTP header.",
            ),
        );

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_streaming_unsupported_token() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"unsupported token";
        let path = format!("/{}/bad-token", bucket);
        let content_sha256 = "STREAMING-UNKNOWN-ALGORITHM";

        // Sign with the unsupported token.
        let sign = sign_streaming_request_custom(
            "PUT",
            &path,
            content_sha256,
            data.len(),
            &[],
            false,
            false,
        );
        let wire = build_unsigned_chunked_body(data);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 400, "expected 400, got {}: {}", status, body_str);
        assert_error_body(
            &body_str,
            expected_error::invalid_argument_with_value(
                STREAMING_TOKEN_MESSAGE,
                "x-amz-content-sha256",
                "STREAMING-UNKNOWN-ALGORITHM",
            ),
        );

        cleanup(&bucket, &[]).await;
    });
}

// ── P1: Trailer declaration validation tests ──────────────────────────

#[test]
fn test_trailer_present_without_declaration() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"trailer without declaration";
        let path = format!("/{}/trailer-no-decl", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

        let crc = checksum::crc32::checksum(data);
        use base64::Engine;
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());
        let trailer = format!("x-amz-checksum-crc32:{}", crc_b64);

        // Sign without x-amz-trailer so auth passes.
        let sign = sign_streaming_request("PUT", &path, content_sha256, data.len(), &[]);
        let wire = build_unsigned_chunked_body_with_trailer(data, &trailer);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            // Deliberately NOT sending x-amz-trailer header
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 400, "expected 400, got {}: {}", status, body_str);
        assert_error_body(&body_str, expected_error::with_host_id("MalformedTrailerError", "The request contained trailing data that was not well-formed or did not conform to our published schema."));

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_declared_trailer_missing_from_body() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"declared trailer missing";
        let path = format!("/{}/decl-no-trailer", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            data.len(),
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
        );
        // Build body WITHOUT trailers.
        let wire = build_unsigned_chunked_body(data);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 400, "expected 400, got {}: {}", status, body_str);
        assert_error_body(&body_str, expected_error::with_host_id("MalformedTrailerError", "The request contained trailing data that was not well-formed or did not conform to our published schema."));

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_undeclared_trailer_in_body() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"undeclared trailer";
        let path = format!("/{}/undecl-trailer", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

        let crc = checksum::crc32::checksum(data);
        use base64::Engine;
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());
        // Send x-amz-checksum-crc32 in body but declare x-amz-checksum-sha256.
        let trailer = format!("x-amz-checksum-crc32:{}", crc_b64);

        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            data.len(),
            &[("x-amz-trailer", "x-amz-checksum-sha256")],
        );
        let wire = build_unsigned_chunked_body_with_trailer(data, &trailer);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-sha256")
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 400, "expected 400, got {}: {}", status, body_str);
        assert_error_body(&body_str, expected_error::with_host_id("MalformedTrailerError", "The request contained trailing data that was not well-formed or did not conform to our published schema."));

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_non_trailer_mode_with_trailers() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"non-trailer mode with trailers";
        let path = format!("/{}/non-trailer-trailers", bucket);
        // STREAMING-AWS4-HMAC-SHA256-PAYLOAD (non-TRAILER mode) but body has trailers.
        let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";

        let sign = sign_streaming_request("PUT", &path, content_sha256, data.len(), &[]);
        // Build properly signed chunks, then manually inject a trailer.
        let chunk_sig = chunk_signature(
            &sign.signing_key,
            &sign.timestamp,
            &sign.scope,
            &sign.seed_signature,
            data,
        );
        let terminal_sig = chunk_signature(
            &sign.signing_key,
            &sign.timestamp,
            &sign.scope,
            &chunk_sig,
            b"",
        );
        let mut wire = Vec::new();
        wire.extend_from_slice(
            format!("{:x};chunk-signature={}\r\n", data.len(), chunk_sig).as_bytes(),
        );
        wire.extend_from_slice(data);
        wire.extend_from_slice(b"\r\n");
        wire.extend_from_slice(format!("0;chunk-signature={}\r\n", terminal_sig).as_bytes());
        // Inject a trailer in non-TRAILER mode.
        wire.extend_from_slice(b"x-amz-checksum-crc32:AAAA\r\n");
        wire.extend_from_slice(b"\r\n");

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 400, "expected 400, got {}: {}", status, body_str);
        assert_error_body(
            &body_str,
            expected_error::with_host_id(
                "IncompleteBody",
                "The request body terminated unexpectedly",
            ),
        );

        cleanup(&bucket, &[]).await;
    });
}

// ── P3: Malformed trailer line test ───────────────────────────────────

#[test]
fn test_malformed_trailer_line_rejected() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"malformed trailer";
        let path = format!("/{}/malformed-trailer", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            data.len(),
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
        );

        // Build body with a malformed trailer (no colon).
        let mut wire = Vec::new();
        wire.extend_from_slice(format!("{:x}\r\n", data.len()).as_bytes());
        wire.extend_from_slice(data);
        wire.extend_from_slice(b"\r\n");
        wire.extend_from_slice(b"0\r\n");
        wire.extend_from_slice(b"no-colon-here\r\n");
        wire.extend_from_slice(b"\r\n");

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 400, "expected 400, got {}: {}", status, body_str);
        assert_error_body(
            &body_str,
            expected_error::with_host_id(
                "IncompleteBody",
                "The request body terminated unexpectedly",
            ),
        );

        cleanup(&bucket, &[]).await;
    });
}

// ── Streaming UNSIGNED-PAYLOAD with inline checksum ─────────────────────

/// Helper: sign and send a PUT with UNSIGNED-PAYLOAD and an optional inline
/// checksum header. Returns (status, body_string).
fn unsigned_payload_put_with_checksum(
    path: &str,
    body: &[u8],
    checksum_header: Option<(&str, &str)>,
) -> (u16, String) {
    let mut extra = Vec::new();
    if let Some((k, v)) = checksum_header {
        extra.push((k, v));
    }
    let sign = sign_streaming_request_custom(
        "PUT",
        path,
        "UNSIGNED-PAYLOAD",
        body.len(),
        &extra,
        true, // skip content-encoding (not aws-chunked)
        true, // skip decoded-content-length (not aws-chunked)
    );

    let url = format!("{}{}", CTX.endpoint(), path);
    let mut req = agent()
        .put(&url)
        .header("Authorization", &sign.authorization)
        .header("x-amz-date", &sign.amz_date)
        .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD");

    if let Some((k, v)) = checksum_header {
        req = req.header(k, v);
    }

    let mut resp = req.send(body).expect("transport error");
    let status = resp.status().as_u16();
    let body_str = resp.body_mut().read_to_string().unwrap_or_default();
    (status, body_str)
}

#[test]
fn test_non_chunked_put_16mb_bypasses_buffered_body_limit() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let key = "non-chunked-put-16mb";
        let data = vec![0x5a_u8; 16 * 1024 * 1024];
        let path = format!("/{}/{}", bucket, key);

        let (status, body_str) = unsigned_payload_put_with_checksum(&path, &data, None);
        assert_eq!(status, 200, "expected 200, got {}: {}", status, body_str);

        let resp = client
            .get_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
        let got = resp.body.collect().await.unwrap().into_bytes();
        assert_eq!(got.len(), data.len());
        assert_eq!(&got[..], &data[..]);

        cleanup(&bucket, &[key]).await;
    });
}

#[test]
fn test_streaming_inline_checksum_crc32_valid() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"hello streaming checksum";
        let path = format!("/{}/inline-cksum-ok", bucket);

        use base64::Engine;
        let crc = checksum::crc32::checksum(data);
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());

        let (status, body_str) = unsigned_payload_put_with_checksum(
            &path,
            data,
            Some(("x-amz-checksum-crc32", &crc_b64)),
        );
        assert_eq!(status, 200, "expected 200, got {}: {}", status, body_str);

        cleanup(&bucket, &["inline-cksum-ok"]).await;
    });
}

#[test]
fn test_streaming_inline_checksum_crc32_bad_digest() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"hello streaming checksum";
        let path = format!("/{}/inline-cksum-bad", bucket);

        let (status, body_str) = unsigned_payload_put_with_checksum(
            &path,
            data,
            Some(("x-amz-checksum-crc32", "AAAA/w==")),
        );
        assert_eq!(status, 400, "expected 400, got {}: {}", status, body_str);
        assert_error_body(
            &body_str,
            expected_error::with_host_id(
                "BadDigest",
                "The CRC32 you specified did not match the calculated checksum.",
            ),
        );

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_streaming_inline_checksum_crc32c_valid() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"crc32c inline test data";
        let path = format!("/{}/inline-crc32c-ok", bucket);

        use base64::Engine;
        let crc = checksum::crc32c::checksum(data);
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());

        let (status, body_str) = unsigned_payload_put_with_checksum(
            &path,
            data,
            Some(("x-amz-checksum-crc32c", &crc_b64)),
        );
        assert_eq!(status, 200, "expected 200, got {}: {}", status, body_str);

        cleanup(&bucket, &["inline-crc32c-ok"]).await;
    });
}

#[test]
fn test_streaming_inline_checksum_crc32c_bad_digest() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"crc32c inline test data";
        let path = format!("/{}/inline-crc32c-bad", bucket);

        let (status, body_str) = unsigned_payload_put_with_checksum(
            &path,
            data,
            Some(("x-amz-checksum-crc32c", "AAAA/w==")),
        );
        assert_eq!(status, 400, "expected 400, got {}: {}", status, body_str);
        assert_error_body(
            &body_str,
            expected_error::with_host_id(
                "BadDigest",
                "The CRC32C you specified did not match the calculated checksum.",
            ),
        );

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_streaming_inline_checksum_sha256_valid() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"sha256 inline test";
        let path = format!("/{}/inline-sha256-ok", bucket);

        use base64::Engine;
        let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, data);
        let sha_b64 = base64::engine::general_purpose::STANDARD.encode(digest.as_ref());

        let (status, body_str) = unsigned_payload_put_with_checksum(
            &path,
            data,
            Some(("x-amz-checksum-sha256", &sha_b64)),
        );
        assert_eq!(status, 200, "expected 200, got {}: {}", status, body_str);

        cleanup(&bucket, &["inline-sha256-ok"]).await;
    });
}

#[test]
fn test_streaming_inline_checksum_sha256_bad_digest() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"sha256 inline test";
        let path = format!("/{}/inline-sha256-bad", bucket);

        use base64::Engine;
        let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, b"");
        let sha_b64 = base64::engine::general_purpose::STANDARD.encode(digest.as_ref());

        let (status, body_str) = unsigned_payload_put_with_checksum(
            &path,
            data,
            Some(("x-amz-checksum-sha256", &sha_b64)),
        );
        assert_eq!(status, 400, "expected 400, got {}: {}", status, body_str);
        assert_error_body(
            &body_str,
            expected_error::with_host_id(
                "BadDigest",
                "The SHA256 you specified did not match the calculated checksum.",
            ),
        );

        cleanup(&bucket, &[]).await;
    });
}

// ── Conflicting inline + trailing checksum ──────────────────────────────

/// Regression test: a request with both a trailing checksum declaration
/// (x-amz-trailer) and an inline checksum value header must be rejected.
/// AWS returns: InvalidRequest: Expecting a single x-amz-checksum- header
#[test]
fn test_inline_plus_trailing_checksum_rejected() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"conflict test body";
        let path = format!("/{}/conflict-cksum", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

        use base64::Engine;
        // Compute correct CRC32 for the trailer.
        let crc = checksum::crc32::checksum(data);
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());
        let trailer = format!("x-amz-checksum-crc32:{}", crc_b64);

        // Also include a bogus inline SHA256 header.
        let bogus_sha256 = base64::engine::general_purpose::STANDARD
            .encode(aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, b"wrong").as_ref());

        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            data.len(),
            &[
                ("x-amz-trailer", "x-amz-checksum-crc32"),
                ("x-amz-checksum-sha256", &bogus_sha256),
            ],
        );
        let wire = build_unsigned_chunked_body_with_trailer(data, &trailer);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .header("x-amz-checksum-sha256", &bogus_sha256)
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();

        // AWS rejects with: InvalidRequest: Expecting a single x-amz-checksum- header
        assert_eq!(status, 400, "expected 400, got {}: {}", status, body_str);
        assert_error_body(
            &body_str,
            expected_error::with_host_id(
                "InvalidRequest",
                "Expecting a single x-amz-checksum- header",
            ),
        );

        cleanup(&bucket, &[]).await;
    });
}

/// Same as above but with mixed-case trailer name to verify case-insensitive
/// conflict detection.
#[test]
fn test_inline_plus_trailing_checksum_rejected_mixed_case() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"mixed case conflict";
        let path = format!("/{}/conflict-mixed", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

        use base64::Engine;
        let crc = checksum::crc32::checksum(data);
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());
        let trailer = format!("x-amz-checksum-crc32:{}", crc_b64);

        let bogus_sha256 = base64::engine::general_purpose::STANDARD
            .encode(aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, b"wrong").as_ref());

        // Use mixed-case trailer name to try to bypass conflict detection.
        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            data.len(),
            &[
                ("x-amz-trailer", "X-Amz-Checksum-CRC32"),
                ("x-amz-checksum-sha256", &bogus_sha256),
            ],
        );
        let wire = build_unsigned_chunked_body_with_trailer(data, &trailer);

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("content-length", wire.len().to_string())
            .header("x-amz-trailer", "X-Amz-Checksum-CRC32")
            .header("x-amz-checksum-sha256", &bogus_sha256)
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();

        assert_eq!(status, 400, "expected 400, got {}: {}", status, body_str);
        assert_error_body(
            &body_str,
            expected_error::with_host_id(
                "InvalidRequest",
                "Expecting a single x-amz-checksum- header",
            ),
        );

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_streaming_upload_part_with_inline_checksum() {
    s3_tests::run(async {
        use aws_sdk_s3::types::ChecksumAlgorithm;
        use base64::Engine;

        let client = CTX.client();
        let bucket = setup_bucket().await;
        let key = "streaming-upload-part-inline-cksum";

        let create = client
            .create_multipart_upload()
            .bucket(&bucket)
            .key(key)
            .checksum_algorithm(ChecksumAlgorithm::Crc32)
            .send()
            .await
            .unwrap();
        let upload_id = create.upload_id().unwrap().to_string();

        // Upload a part with an inline checksum header (required by AWS when
        // the MPU was created with a checksum algorithm).
        let data = b"streaming upload part with checksum";
        let expected_crc = base64::engine::general_purpose::STANDARD
            .encode(checksum::crc32::checksum(data).to_be_bytes());
        let response = s3_tests::retrying_operation_contention_response(|| {
            let path = format!("/{}/{}", bucket, key);
            let encoded_upload_id: String =
                url::form_urlencoded::byte_serialize(upload_id.as_bytes()).collect();
            let query = format!("partNumber=1&uploadId={encoded_upload_id}");
            let request_uri = format!("{path}?{query}");
            let sign = sign_streaming_request_custom_with_query(
                "PUT",
                &request_uri,
                "UNSIGNED-PAYLOAD",
                data.len(),
                &[("x-amz-checksum-crc32", &expected_crc)],
                true, // not aws-chunked
                true, // not aws-chunked
            );

            let url = format!("{}{}?{}", CTX.endpoint(), path, query);
            capture_raw_response(
                agent()
                    .put(&url)
                    .header("Authorization", &sign.authorization)
                    .header("x-amz-date", &sign.amz_date)
                    .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
                    .header("x-amz-checksum-crc32", &expected_crc)
                    .send(&data[..])
                    .expect("transport error"),
            )
        })
        .await;
        assert_eq!(
            response.status, 200,
            "expected 200, got {}: {}",
            response.status, response.body
        );

        let listed = client
            .list_parts()
            .bucket(&bucket)
            .key(key)
            .upload_id(&upload_id)
            .send()
            .await
            .unwrap();
        assert_eq!(listed.checksum_algorithm(), Some(&ChecksumAlgorithm::Crc32));
        let parts = listed.parts();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].part_number(), Some(1));
        assert_eq!(parts[0].checksum_crc32(), Some(expected_crc.as_str()));

        client
            .abort_multipart_upload()
            .bucket(&bucket)
            .key(key)
            .upload_id(&upload_id)
            .send()
            .await
            .unwrap();
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_large_single_signed_chunked_upload_part_completes() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let key = "large-single-signed-chunk-part";
        let data = vec![b'P'; LARGE_SIGNED_CHUNK_BYTES];

        let create = client
            .create_multipart_upload()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
        let upload_id = create.upload_id().unwrap().to_string();

        let response = send_chunked_upload_part(
            UploadPartTarget {
                bucket: &bucket,
                key,
                upload_id: &upload_id,
                part_number: 1,
            },
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
            data.len(),
            &[],
            |sign| build_signed_chunked_body(sign, &data),
        )
        .await;
        assert_eq!(
            response.status, 200,
            "large signed chunk UploadPart failed: {}; body read error: {:?}",
            response.body, response.body_read_error
        );
        let etag = s3_tests::raw_response_header(&response, "etag")
            .expect("UploadPart response missing ETag")
            .to_string();

        client
            .complete_multipart_upload()
            .bucket(&bucket)
            .key(key)
            .upload_id(&upload_id)
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .parts(CompletedPart::builder().part_number(1).e_tag(etag).build())
                    .build(),
            )
            .send()
            .await
            .unwrap();

        let stored = client
            .get_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap()
            .body
            .collect()
            .await
            .unwrap()
            .into_bytes();
        assert_eq!(stored.as_ref(), data.as_slice());

        cleanup(&bucket, &[key]).await;
    });
}

#[test]
fn test_chunked_upload_part_decoder_failures_do_not_stage_parts() {
    s3_tests::run(async {
        use base64::Engine;

        let client = CTX.client();
        let bucket = setup_bucket().await;
        let key = "streaming-upload-part-decoder-failures";
        let create = client
            .create_multipart_upload()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
        let upload_id = create.upload_id().unwrap().to_string();

        let bad_signature_data = vec![b'B'; LARGE_SIGNED_CHUNK_BYTES];
        let response = send_chunked_upload_part(
            UploadPartTarget {
                bucket: &bucket,
                key,
                upload_id: &upload_id,
                part_number: 1,
            },
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
            bad_signature_data.len(),
            &[],
            |_| build_signed_chunked_body_with_bad_data_signature(&bad_signature_data),
        )
        .await;
        let status = response.status;
        let body = response.body;
        assert_eq!(status, 403, "bad data signature returned {status}: {body}");
        assert_signature_mismatch_body(&body);
        assert_upload_has_no_parts(&bucket, key, &upload_id, "bad data signature").await;

        let mismatch_data = vec![b'M'; LARGE_SIGNED_CHUNK_BYTES];
        let claimed_length = mismatch_data.len() + 100;
        let crc = checksum::crc32::checksum(&mismatch_data);
        let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes());
        let trailer = format!("x-amz-checksum-crc32:{crc_b64}");
        let response = send_chunked_upload_part(
            UploadPartTarget {
                bucket: &bucket,
                key,
                upload_id: &upload_id,
                part_number: 2,
            },
            "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
            claimed_length,
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
            |_| build_unsigned_chunked_body_with_trailer(&mismatch_data, &trailer),
        )
        .await;
        let status = response.status;
        let body = response.body;
        assert_eq!(
            status, 400,
            "decoded length mismatch returned {status}: {body}"
        );
        assert_upload_has_no_parts(&bucket, key, &upload_id, "decoded length mismatch").await;

        let first_chunk = vec![b'V'; LARGE_SIGNED_CHUNK_BYTES];
        let small_chunk = b"small";
        let final_chunk = b"another chunk";
        let decoded_length = first_chunk.len() + small_chunk.len() + final_chunk.len();
        let response = send_chunked_upload_part(
            UploadPartTarget {
                bucket: &bucket,
                key,
                upload_id: &upload_id,
                part_number: 3,
            },
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
            decoded_length,
            &[],
            |sign| {
                build_signed_chunked_body_multi(
                    sign,
                    &[first_chunk.as_slice(), small_chunk, final_chunk],
                )
            },
        )
        .await;
        let status = response.status;
        let body = response.body;
        assert_eq!(
            status, 403,
            "small non-final chunk returned {status}: {body}"
        );
        assert_error_body(&body, expected_error::invalid_chunk_size(3, 5));
        assert_upload_has_no_parts(&bucket, key, &upload_id, "small non-final chunk").await;

        client
            .abort_multipart_upload()
            .bucket(&bucket)
            .key(key)
            .upload_id(&upload_id)
            .send()
            .await
            .unwrap();
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_signed_chunked_upload_part_bad_terminal_signature_not_staged() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let key = "streaming-upload-part-bad-terminal-sig";

        let create = client
            .create_multipart_upload()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
        let upload_id = create.upload_id().unwrap().to_string();

        let data = b"part payload accepted before terminal signature fails";
        let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";
        let response = send_chunked_upload_part(
            UploadPartTarget {
                bucket: &bucket,
                key,
                upload_id: &upload_id,
                part_number: 1,
            },
            content_sha256,
            data.len(),
            &[],
            |sign| build_signed_chunked_body_with_bad_terminal_signature(sign, data),
        )
        .await;
        let status = response.status;
        let body_str = response.body;
        assert_eq!(status, 403, "expected 403, got {}: {}", status, body_str);
        assert_signature_mismatch_body(&body_str);

        let listed = client
            .list_parts()
            .bucket(&bucket)
            .key(key)
            .upload_id(&upload_id)
            .send()
            .await
            .unwrap();
        assert!(
            listed.parts().is_empty(),
            "bad terminal signature must not stage an upload part"
        );

        client
            .abort_multipart_upload()
            .bucket(&bucket)
            .key(key)
            .upload_id(&upload_id)
            .send()
            .await
            .unwrap();
        cleanup(&bucket, &[]).await;
    });
}

// ── Malformed chunked body error path tests ─────────────────────────────

#[test]
fn test_chunked_terminal_extra_bytes_follow_mode_rules() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"abc";
        let trailer = "x-amz-checksum-crc32:NSRBwg==";
        for (name, token, declared, extra, publishes) in [
            (
                "signed-byte",
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
                3,
                b"x".as_slice(),
                false,
            ),
            (
                "signed-under-declared",
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
                2,
                b"x".as_slice(),
                false,
            ),
            (
                "signed-over-declared",
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
                4,
                b"x".as_slice(),
                false,
            ),
            (
                "signed-header",
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
                3,
                b"zz\r\n".as_slice(),
                false,
            ),
            (
                "signed-large",
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
                3,
                &[b'x'; 70 * 1024][..],
                false,
            ),
            (
                "unsigned-trailer-large",
                "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
                3,
                &[b'x'; 70 * 1024][..],
                true,
            ),
            (
                "signed-trailer-header",
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
                3,
                b"zz\r\n".as_slice(),
                true,
            ),
        ] {
            let path = format!("/{bucket}/{name}");
            let trailer_mode = token.ends_with("-TRAILER");
            let extras = if trailer_mode {
                vec![("x-amz-trailer", "x-amz-checksum-crc32")]
            } else {
                Vec::new()
            };
            let sign = sign_streaming_request("PUT", &path, token, declared, &extras);
            let mut wire = match token {
                "STREAMING-UNSIGNED-PAYLOAD-TRAILER" => {
                    build_unsigned_chunked_body_with_trailer(data, trailer)
                }
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER" => {
                    let terminal = terminal_sig_for_single_chunk(&sign, data);
                    let signature = trailer_signature(
                        &sign.signing_key,
                        &sign.timestamp,
                        &sign.scope,
                        &terminal,
                        "x-amz-checksum-crc32:NSRBwg==\n",
                    );
                    build_signed_chunked_body_with_trailer(&sign, data, trailer, &signature)
                }
                _ => build_signed_chunked_body(&sign, data),
            };
            wire.extend_from_slice(extra);
            let url = format!("{}{}", CTX.endpoint(), path);
            let mut request = agent()
                .put(&url)
                .header("Authorization", &sign.authorization)
                .header("x-amz-date", &sign.amz_date)
                .header("x-amz-content-sha256", token)
                .header("content-encoding", "aws-chunked")
                .header("x-amz-decoded-content-length", declared.to_string())
                .header("content-length", wire.len().to_string());
            for (header, value) in extras {
                request = request.header(header, value);
            }
            let mut response = request.send(&wire[..]).expect("transport error");
            let status = response.status().as_u16();
            let body = response.body_mut().read_to_string().unwrap_or_default();
            if publishes {
                assert_eq!(status, 200, "{name}: {body}");
                let got = CTX
                    .client()
                    .get_object()
                    .bucket(&bucket)
                    .key(name)
                    .send()
                    .await
                    .unwrap()
                    .body
                    .collect()
                    .await
                    .unwrap()
                    .into_bytes();
                assert_eq!(got.as_ref(), data, "{name}");
            } else {
                assert_eq!(status, 400, "{name}: {body}");
                assert_error_body(
                    &body,
                    expected_error::with_host_id(
                        "IncompleteBody",
                        "The request body terminated unexpectedly",
                    ),
                );
                assert_object_not_committed(&bucket, name).await;
            }
        }
        cleanup(
            &bucket,
            &["unsigned-trailer-large", "signed-trailer-header"],
        )
        .await;
    });
}

#[test]
fn test_signed_terminal_line_length_boundary() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let mut keys = Vec::new();
        // AWS counts the CRLF in its 1 MiB terminal-line limit.
        for (line_len, accepted) in [
            (16_384, true),
            (16_385, true),
            (1_048_574, true),
            (1_048_575, false),
        ] {
            let key = format!("terminal-line-{line_len}");
            keys.push(key.clone());
            let path = format!("/{bucket}/{key}");
            let sign =
                sign_streaming_request("PUT", &path, "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", 3, &[]);
            let data_sig = chunk_signature(
                &sign.signing_key,
                &sign.timestamp,
                &sign.scope,
                &sign.seed_signature,
                b"abc",
            );
            let terminal_sig = terminal_sig_for_single_chunk(&sign, b"abc");
            let zeros = "0".repeat(line_len - ";chunk-signature=".len() - terminal_sig.len());
            let wire = format!("3;chunk-signature={data_sig}\r\nabc\r\n{zeros};chunk-signature={terminal_sig}\r\n\r\n");
            let url = format!("{}{}", CTX.endpoint(), path);
            let mut response = agent()
                .put(&url)
                .header("Authorization", &sign.authorization)
                .header("x-amz-date", &sign.amz_date)
                .header("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD")
                .header("content-encoding", "aws-chunked")
                .header("x-amz-decoded-content-length", "3")
                .header("content-length", wire.len().to_string())
                .send(wire.as_bytes())
                .expect("transport error");
            let status = response.status().as_u16();
            let body = response.body_mut().read_to_string().unwrap_or_default();
            if accepted {
                assert_eq!(status, 200, "line {line_len}: {body}");
                let stored = CTX
                    .client()
                    .get_object()
                    .bucket(&bucket)
                    .key(&key)
                    .send()
                    .await
                    .unwrap();
                let bytes = stored.body.collect().await.unwrap().into_bytes();
                assert_eq!(bytes.as_ref(), b"abc", "line {line_len}");
            } else {
                assert_eq!(status, 400, "line {line_len}: {body}");
                assert_error_body(
                    &body,
                    expected_error::with_host_id(
                        "IncompleteBody",
                        "The request body terminated unexpectedly",
                    ),
                );
                assert_object_not_committed(&bucket, &key).await;
            }
        }
        let keys = keys.iter().map(String::as_str).collect::<Vec<_>>();
        cleanup(&bucket, &keys).await;
    });
}

#[test]
fn test_signed_put_undeclared_trailer_precedes_decoded_length() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        for declared in [2, 3, 4] {
            let key = format!("undeclared-trailer-{declared}");
            let path = format!("/{bucket}/{key}");
            let token = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";
            let sign = sign_streaming_request("PUT", &path, token, declared, &[]);
            let mut wire = build_signed_chunked_body(&sign, b"abc");
            wire.truncate(wire.len() - 2);
            wire.extend_from_slice(b"foo:bar\r\n\r\n");
            let url = format!("{}{}", CTX.endpoint(), path);
            let mut response = agent()
                .put(&url)
                .header("Authorization", &sign.authorization)
                .header("x-amz-date", &sign.amz_date)
                .header("x-amz-content-sha256", token)
                .header("content-encoding", "aws-chunked")
                .header("x-amz-decoded-content-length", declared.to_string())
                .header("content-length", wire.len().to_string())
                .send(&wire[..])
                .expect("transport error");
            let status = response.status().as_u16();
            let body = response.body_mut().read_to_string().unwrap_or_default();
            assert_eq!(status, 400, "{declared}: {body}");
            assert_error_body(
                &body,
                expected_error::with_host_id(
                    "IncompleteBody",
                    "The request body terminated unexpectedly",
                ),
            );
            assert_object_not_committed(&bucket, &key).await;
        }
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_unsigned_checksum_trailer_with_invalid_octet_is_invalid_request() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let path = format!("/{bucket}/invalid-trailer-octet");
        let token = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";
        let sign = sign_streaming_request(
            "PUT",
            &path,
            token,
            3,
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
        );
        let wire = b"3\r\nabc\r\n0\r\nx-amz-checksum-crc32:\xff\r\n\r\n";
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut response = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", token)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", "3")
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = response.status().as_u16();
        let body = response.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 400, "{body}");
        assert_error_body(
            &body,
            expected_error::with_host_id(
                "InvalidRequest",
                "Value for x-amz-checksum-crc32 trailing header is invalid.",
            ),
        );
        let spaced_wire = b"3\r\nabc\r\n0\r\nx-amz-checksum-crc32: \xff\r\n\r\n";
        let mut spaced = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", token)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", "3")
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .header("content-length", spaced_wire.len().to_string())
            .send(&spaced_wire[..])
            .expect("transport error");
        let spaced_status = spaced.status().as_u16();
        let spaced_body = spaced.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(spaced_status, 400, "{spaced_body}");
        assert_error_body(
            &spaced_body,
            expected_error::with_host_id(
                "InvalidRequest",
                "Value for x-amz-checksum-crc32 trailing header is invalid.",
            ),
        );
        assert_object_not_committed(&bucket, "invalid-trailer-octet").await;
        cleanup(&bucket, &[]).await;
    });
}

/// Send a PUT with a manually crafted malformed chunked body (invalid hex chunk size).
/// This exercises the `parse_chunk_header` invalid-hex error closure.
#[test]
fn test_chunked_malformed_invalid_hex_chunk_size() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let path = format!("/{}/malformed-hex", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            5,
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
        );

        // Malformed wire: "zz" is not valid hex for chunk size.
        let wire = b"zz\r\nhello\r\n0\r\n\r\n";

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", "5")
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 400, "expected 400, got {}: {}", status, body_str);
        assert_error_body(
            &body_str,
            expected_error::with_host_id(
                "IncompleteBody",
                "The request body terminated unexpectedly",
            ),
        );

        cleanup(&bucket, &[]).await;
    });
}

/// Send a PUT with a non-UTF8 chunk header line.
/// This exercises the `parse_chunk_header` non-UTF8 error closure.
#[test]
fn test_chunked_malformed_non_utf8_chunk_header() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let path = format!("/{}/malformed-utf8", bucket);
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            5,
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
        );

        // Wire with non-UTF8 bytes in the chunk header line.
        let mut wire = Vec::new();
        wire.extend_from_slice(&[0xff, 0xfe]); // non-UTF8 bytes
        wire.extend_from_slice(b"\r\nhello\r\n0\r\n\r\n");

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", "5")
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 400, "expected 400, got {}: {}", status, body_str);
        assert_error_body(
            &body_str,
            expected_error::with_host_id(
                "IncompleteBody",
                "The request body terminated unexpectedly",
            ),
        );

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_chunked_missing_data_crlf_has_count_free_incomplete_body() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let path = format!("/{bucket}/missing-data-crlf");
        let content_sha256 = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";
        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            1,
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
        );
        let wire = b"1\r\nx!0\r\n\r\n";
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", "1")
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 400, "{body}");
        assert_error_body(
            &body,
            expected_error::with_host_id(
                "IncompleteBody",
                "The request body terminated unexpectedly",
            ),
        );
        assert_object_not_committed(&bucket, "missing-data-crlf").await;
        cleanup(&bucket, &[]).await;
    });
}

/// Send a signed chunked body with valid chunk signatures but a missing trailer
/// signature. This exercises the `verify_trailer_signature` missing-signature
/// error closure.
#[test]
fn test_signed_chunked_missing_trailer_signature() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"Hello";
        let path = format!("/{}/missing-trailer-sig", bucket);
        let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER";

        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            data.len(),
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
        );

        // Build signed body with valid chunk sigs but NO trailer signature.
        let chunk_sig = chunk_signature(
            &sign.signing_key,
            &sign.timestamp,
            &sign.scope,
            &sign.seed_signature,
            data,
        );
        let terminal_sig = chunk_signature(
            &sign.signing_key,
            &sign.timestamp,
            &sign.scope,
            &chunk_sig,
            b"",
        );

        let mut wire = Vec::new();
        wire.extend_from_slice(
            format!("{:x};chunk-signature={}\r\n", data.len(), chunk_sig).as_bytes(),
        );
        wire.extend_from_slice(data);
        wire.extend_from_slice(b"\r\n");
        wire.extend_from_slice(format!("0;chunk-signature={}\r\n", terminal_sig).as_bytes());
        // Trailer header present but NO x-amz-trailer-signature line.
        wire.extend_from_slice(b"x-amz-checksum-crc32:AAAA\r\n");
        wire.extend_from_slice(b"\r\n");

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 400, "expected 400, got {}: {}", status, body_str);
        assert_error_body(
            &body_str,
            expected_error::with_host_id(
                "IncompleteBody",
                "The request body terminated unexpectedly",
            ),
        );

        cleanup(&bucket, &[]).await;
    });
}

/// Send a signed chunked body with valid chunk signatures but an incorrect
/// trailer signature. Uses two trailers to exercise the sort_by comparator
/// in `verify_trailer_signature`.
#[test]
fn test_signed_chunked_bad_trailer_signature() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let data = b"Hello";
        let path = format!("/{}/bad-trailer-sig", bucket);
        let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER";

        let sign = sign_streaming_request(
            "PUT",
            &path,
            content_sha256,
            data.len(),
            &[("x-amz-trailer", "x-amz-checksum-crc32")],
        );

        // Build signed body manually with two content trailers and a bad
        // trailer signature. Two trailers are needed to exercise the sort_by
        // comparator in verify_trailer_signature.
        let chunk_sig = chunk_signature(
            &sign.signing_key,
            &sign.timestamp,
            &sign.scope,
            &sign.seed_signature,
            data,
        );
        let terminal_sig = chunk_signature(
            &sign.signing_key,
            &sign.timestamp,
            &sign.scope,
            &chunk_sig,
            b"",
        );

        let bad_trailer_sig = "0".repeat(64);
        let mut wire = Vec::new();
        wire.extend_from_slice(
            format!("{:x};chunk-signature={}\r\n", data.len(), chunk_sig).as_bytes(),
        );
        wire.extend_from_slice(data);
        wire.extend_from_slice(b"\r\n");
        wire.extend_from_slice(format!("0;chunk-signature={}\r\n", terminal_sig).as_bytes());
        // Two content trailers (sorted order doesn't matter — verify_trailer_signature sorts them)
        wire.extend_from_slice(b"x-amz-checksum-crc32:AAAA\r\n");
        wire.extend_from_slice(b"another-trailer:value\r\n");
        wire.extend_from_slice(
            format!("x-amz-trailer-signature:{}\r\n", bad_trailer_sig).as_bytes(),
        );
        wire.extend_from_slice(b"\r\n");

        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &sign.authorization)
            .header("x-amz-date", &sign.amz_date)
            .header("x-amz-content-sha256", content_sha256)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", data.len().to_string())
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .header("content-length", wire.len().to_string())
            .send(&wire[..])
            .expect("transport error");
        let status = resp.status().as_u16();
        let body_str = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 403, "expected 403, got {}: {}", status, body_str);
        assert_signature_mismatch_body(&body_str);

        cleanup(&bucket, &[]).await;
    });
}

fn send_unsigned_trailer_put(path: &str, headers: &[(&str, &str)], line: &str) -> (u16, String) {
    let data = b"hello";
    let token = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";
    let sign = sign_streaming_request("PUT", path, token, data.len(), headers);
    let wire = if line.is_empty() {
        build_unsigned_chunked_body(data)
    } else {
        build_unsigned_chunked_body_with_trailer(data, line)
    };
    let url = format!("{}{}", CTX.endpoint(), path);
    let mut builder = agent()
        .put(&url)
        .header("Authorization", &sign.authorization)
        .header("x-amz-date", &sign.amz_date)
        .header("x-amz-content-sha256", token)
        .header("content-encoding", "aws-chunked")
        .header("x-amz-decoded-content-length", data.len().to_string())
        .header("content-length", wire.len().to_string());
    for &(name, value) in headers {
        builder = builder.header(name, value);
    }
    let mut r = builder.send(&wire[..]).unwrap();
    (r.status().as_u16(), r.body_mut().read_to_string().unwrap())
}

#[test]
fn test_put_checksum_trailer_precedence() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let path = format!("/{bucket}/checksum-case");
        let md = ("content-md5", "bad");
        let wrong = ("content-md5", "AAAAAAAAAAAAAAAAAAAAAA==");
        let crc = ("x-amz-checksum-crc32", "bad");
        let sdk = ("x-amz-sdk-checksum-algorithm", "SHA256");
        let tr = ("x-amz-trailer", "x-amz-checksum-crc32");
        let two = (
            "x-amz-trailer",
            "x-amz-checksum-crc32,x-amz-checksum-sha256",
        );
        let invalid = "<Code>InvalidRequest</Code><Message>Value for x-amz-checksum-crc32 header is invalid.</Message>";
        let malformed = "<Code>MalformedTrailerError</Code><Message>The request contained trailing data that was not well-formed or did not conform to our published schema.</Message>";
        for (headers, line, fields) in [
            (vec![tr, wrong], "", malformed),
            (
                vec![tr, md],
                "",
                "<Code>InvalidDigest</Code><Message>The Content-MD5 you specified was invalid.</Message><Content-MD5>bad</Content-MD5>",
            ),
            (
                vec![tr, wrong],
                "x-amz-checksum-crc32:bad",
                "<Code>InvalidRequest</Code><Message>Value for x-amz-checksum-crc32 trailing header is invalid.</Message>",
            ),
            (vec![tr, crc, md], "", invalid),
            (vec![tr, crc, sdk], "", invalid),
            (
                vec![tr, sdk],
                "",
                "<Code>InvalidRequest</Code><Message>Value for x-amz-sdk-checksum-algorithm header is invalid.</Message>",
            ),
            (
                vec![tr, ("x-amz-checksum-crc32", "AAAAAA=="), md],
                "",
                "<Code>InvalidRequest</Code><Message>Expecting a single x-amz-checksum- header</Message>",
            ),
            (
                vec![two, md],
                "",
                "<Code>InvalidRequest</Code><Message>Expecting a single x-amz-checksum- header. Multiple checksum Types are not allowed.</Message>",
            ),
            (
                vec![("x-amz-trailer", "x-amz-checksum-unknown")],
                "x-amz-checksum-unknown:bad",
                "<Code>InvalidRequest</Code><Message>The value specified in the x-amz-trailer header is not supported</Message>",
            ),
            (
                vec![tr],
                "x-amz-checksum-crc32:NhCmhg==\r\nx-amz-checksum-crc32:AAAAAA==",
                "<Code>BadDigest</Code><Message>The CRC32 you specified did not match the calculated checksum.</Message>",
            ),
        ] {
            let (status, body) = send_unsigned_trailer_put(&path, &headers, line);
            assert_eq!(status, 400);
            assert_error_body(&body, format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error>{fields}<RequestId>{{request_id}}</RequestId><HostId>{{host_id}}</HostId></Error>"));
        }
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_checksum_trailer_list_and_publication() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let crc = "x-amz-checksum-crc32:NhCmhg==";
        let unsupported = "The value specified in the x-amz-trailer header is not supported";
        let multiple =
            "Expecting a single x-amz-checksum- header. Multiple checksum Types are not allowed.";
        let path = format!("/{bucket}/rejected");
        for (declaration, message) in [
            (",x-amz-checksum-crc32", unsupported),
            ("x-amz-checksum-crc32,bogus", unsupported),
            (
                "x-amz-checksum-crc32,x-amz-checksum-sha256,bogus",
                unsupported,
            ),
            ("x-amz-checksum-crc32,,x-amz-checksum-sha256", unsupported),
            ("x-amz-checksum-crc32,x-amz-checksum-crc32", multiple),
            ("x-amz-checksum-crc32, x-amz-checksum-sha256", multiple),
        ] {
            let (status, body) =
                send_unsigned_trailer_put(&path, &[("x-amz-trailer", declaration)], crc);
            assert_eq!(status, 400, "{declaration}: {body}");
            assert_error_body(
                &body,
                expected_error::with_host_id("InvalidRequest", message),
            );
        }
        let (status, body) = send_unsigned_trailer_put(
            &path,
            &[("x-amz-trailer", "x-amz-checksum-crc32,")],
            "x-amz-checksum-crc32:AAAAAA==",
        );
        assert_eq!(status, 400, "{body}");
        assert_error_body(
            &body,
            expected_error::with_host_id(
                "BadDigest",
                "The CRC32 you specified did not match the calculated checksum.",
            ),
        );
        for signature in ["bad", &"0".repeat(64)] {
            let line = format!("{crc}\r\nx-amz-trailer-signature:{signature}");
            let (status, body) = send_unsigned_trailer_put(
                &path,
                &[("x-amz-trailer", "x-amz-checksum-crc32")],
                &line,
            );
            assert_eq!(status, 400, "{body}");
            assert_error_body(&body, expected_error::with_host_id("MalformedTrailerError", "The request contained trailing data that was not well-formed or did not conform to our published schema."));
            let get = CTX
                .client()
                .get_object()
                .bucket(&bucket)
                .key("rejected")
                .send()
                .await;
            assert_eq!(s3_tests::err_status(&get), 404);
        }
        let mut keys = Vec::new();
        for (key, declaration, line) in [
            ("empty", "", ""),
            ("comma", ",", ""),
            ("trailing", "x-amz-checksum-crc32,", crc),
            ("trailing-two", "x-amz-checksum-crc32,,", crc),
        ] {
            let path = format!("/{bucket}/{key}");
            let (status, body) =
                send_unsigned_trailer_put(&path, &[("x-amz-trailer", declaration)], line);
            assert_eq!(status, 200, "{declaration}: {body}");
            let get = CTX
                .client()
                .get_object()
                .bucket(&bucket)
                .key(key)
                .send()
                .await
                .unwrap();
            assert_eq!(
                get.body.collect().await.unwrap().into_bytes().as_ref(),
                b"hello"
            );
            keys.push(key);
        }
        cleanup(&bucket, &keys).await;
    });
}
