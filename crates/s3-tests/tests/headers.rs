// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::time::{SystemTime, UNIX_EPOCH};

use auth::canonical::{canonical_query_string, uri_encode};
use aws_lc_rs::{digest, hmac};
use aws_sdk_s3::primitives::ByteStream;
use base64::Engine;
use s3_tests::{
    assert_s3_err_code, send_signed_request,
    shape::{assert_shape, error_response_headers, expected_error, shape},
    unique_account_regional_bucket, unique_bucket, SignedRequestCredentials, CTX,
};
use s3_types::requires_sigv4;

// ── Helpers ─────────────────────────────────────────────────────────────

fn agent() -> s3_tests::Agent {
    s3_tests::test_agent()
}

fn raw_signed_request(method: &str, path: &str, body: &[u8]) -> (u16, String) {
    let s = Signer::new(method, path)
        .body_hash(&sha256_hex(body))
        .sign();
    let url = format!("{}{}", CTX.endpoint(), path);
    let mut response = match method {
        "GET" => agent()
            .get(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .call()
            .expect("transport error"),
        "HEAD" => agent()
            .head(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .call()
            .expect("transport error"),
        "DELETE" => agent()
            .delete(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .call()
            .expect("transport error"),
        "PUT" => agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .send(body)
            .expect("transport error"),
        other => panic!("unsupported method: {other}"),
    };
    let status = response.status().as_u16();
    let body = response.body_mut().read_to_string().unwrap_or_default();
    (status, body)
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

fn assert_error_code(body: &str, code: &str) {
    let expected = format!("<Code>{}</Code>", code);
    assert!(
        body.contains(&expected),
        "expected {} in body: {}",
        expected,
        body
    );
}

// ── Crypto helpers (duplicated from presigned.rs) ───────────────────────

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

fn amz_date_at(secs: u64) -> String {
    let days = secs / 86400;
    let (year, month, day) = days_to_ymd(days);
    let time_of_day = secs % 86400;
    let hour = time_of_day / 3600;
    let minute = (time_of_day % 3600) / 60;
    let second = time_of_day % 60;
    format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        year, month, day, hour, minute, second
    )
}

fn current_http_date() -> String {
    const WEEKDAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];

    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let days = secs / 86_400;
    let (year, month, day) = days_to_ymd(days);
    let secs_today = secs % 86_400;
    let hour = secs_today / 3_600;
    let minute = (secs_today % 3_600) / 60;
    let second = secs_today % 60;
    let weekday = WEEKDAYS[(days % 7) as usize];
    let month_name = MONTHS[(month - 1) as usize];

    format!("{weekday}, {day:02} {month_name} {year:04} {hour:02}:{minute:02}:{second:02} GMT")
}

fn sigv2_authorization(bucket: &str, date: &str) -> String {
    let string_to_sign = format!("GET\n\n\n{date}\n/{bucket}");
    let key = hmac::Key::new(
        hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY,
        CTX.secret_key().as_bytes(),
    );
    let signature = hmac::sign(&key, string_to_sign.as_bytes());
    let signature_b64 = base64::engine::general_purpose::STANDARD.encode(signature.as_ref());
    format!("AWS {}:{signature_b64}", CTX.access_key())
}

fn sigv2_unsupported_in_region(region: &str) -> bool {
    requires_sigv4(region)
}

fn host() -> &'static str {
    CTX.endpoint()
        .trim_start_matches("http://")
        .trim_start_matches("https://")
}

// ── SigV4 Header-Auth Signer ────────────────────────────────────────────

struct SignedHeaders {
    authorization: String,
    amz_date: String,
    amz_content_sha256: String,
}

struct Signer {
    method: String,
    path: String,
    query: String,
    access_key: String,
    secret_key: String,
    region: String,
    service: String,
    body_hash: Option<String>,
    sign_content_sha256: bool,
    timestamp_header: &'static str,
    extra_headers: Vec<(String, String)>,
    timestamp: Option<u64>,
}

impl Signer {
    fn new(method: &str, path: &str) -> Self {
        Self {
            method: method.to_string(),
            path: path.to_string(),
            query: String::new(),
            access_key: CTX.access_key().to_string(),
            secret_key: CTX.secret_key().to_string(),
            region: CTX.region().to_string(),
            service: "s3".to_string(),
            body_hash: None,
            sign_content_sha256: true,
            timestamp_header: "x-amz-date",
            extra_headers: Vec::new(),
            timestamp: None,
        }
    }

    fn access_key(mut self, key: &str) -> Self {
        self.access_key = key.to_string();
        self
    }

    fn secret_key(mut self, key: &str) -> Self {
        self.secret_key = key.to_string();
        self
    }

    fn region(mut self, region: &str) -> Self {
        self.region = region.to_string();
        self
    }

    fn service(mut self, service: &str) -> Self {
        self.service = service.to_string();
        self
    }

    fn query(mut self, query: &str) -> Self {
        self.query = query.to_string();
        self
    }

    fn body_hash(mut self, hash: &str) -> Self {
        self.body_hash = Some(hash.to_string());
        self
    }

    fn omit_content_sha256_header(mut self) -> Self {
        self.sign_content_sha256 = false;
        self
    }

    fn omit_content_sha256_from_signed_headers(mut self) -> Self {
        self.sign_content_sha256 = false;
        self
    }

    fn use_date_header(mut self) -> Self {
        self.timestamp_header = "date";
        self
    }

    fn header(mut self, name: &str, value: &str) -> Self {
        self.extra_headers
            .push((name.to_ascii_lowercase(), value.to_string()));
        self
    }

    fn at_time(mut self, epoch_secs: u64) -> Self {
        self.timestamp = Some(epoch_secs);
        self
    }

    fn sign(self) -> SignedHeaders {
        let secs = self.timestamp.unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs()
        });
        let date_long = amz_date_at(secs);
        let date_short = &date_long[..8];

        let content_sha256 = self.body_hash.unwrap_or_else(|| sha256_hex(b""));

        let host_val = host();
        let mut headers = vec![
            ("host".to_string(), host_val.to_string()),
            (self.timestamp_header.to_string(), date_long.clone()),
        ];
        if self.sign_content_sha256 {
            headers.push(("x-amz-content-sha256".to_string(), content_sha256.clone()));
        }
        headers.extend(self.extra_headers);
        headers.sort_by(|a, b| a.0.cmp(&b.0));
        let signed_headers = headers
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>()
            .join(";");
        let canonical_headers: String = headers
            .iter()
            .map(|(name, value)| format!("{name}:{value}\n"))
            .collect();

        let canonical_query = canonical_query_string(&self.query);
        let canonical_request = format!(
            "{}\n{}\n{}\n{}\n{}\n{}",
            self.method,
            self.path,
            canonical_query,
            canonical_headers,
            signed_headers,
            content_sha256
        );

        let canonical_hash = sha256_hex(canonical_request.as_bytes());
        let scope = format!(
            "{}/{}/{}/aws4_request",
            date_short, self.region, self.service
        );
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{}\n{}\n{}",
            date_long, scope, canonical_hash
        );

        let signing_key =
            derive_signing_key(&self.secret_key, date_short, &self.region, &self.service);
        let signature = hmac_sha256(signing_key.as_ref(), string_to_sign.as_bytes());
        let sig_hex = hex_encode(signature.as_ref());

        let credential = format!(
            "{}/{}/{}/{}/aws4_request",
            self.access_key, date_short, self.region, self.service
        );
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}, SignedHeaders={}, Signature={}",
            credential, signed_headers, sig_hex
        );

        SignedHeaders {
            authorization,
            amz_date: date_long,
            amz_content_sha256: content_sha256,
        }
    }
}

fn sign_raw_header(
    method: &str,
    path: &str,
    body: &[u8],
    name: &str,
    value: &[u8],
) -> SignedHeaders {
    let mut signature = Signer::new(method, path)
        .body_hash(&sha256_hex(body))
        .header(name, "�")
        .sign();
    let signed_headers = signature
        .authorization
        .split_once("SignedHeaders=")
        .unwrap()
        .1
        .split_once(", Signature=")
        .unwrap()
        .0;
    let mut fields = vec![
        ("host", host().as_bytes().to_vec()),
        ("x-amz-date", signature.amz_date.as_bytes().to_vec()),
        (
            "x-amz-content-sha256",
            signature.amz_content_sha256.as_bytes().to_vec(),
        ),
        (name, value.to_vec()),
    ];
    fields.sort_by_key(|(name, _)| *name);
    let mut canonical = format!("{method}\n{path}\n\n").into_bytes();
    for (name, value) in fields {
        canonical.extend_from_slice(name.as_bytes());
        canonical.push(b':');
        canonical.extend_from_slice(&value);
        canonical.push(b'\n');
    }
    canonical.extend_from_slice(
        format!("\n{signed_headers}\n{}", signature.amz_content_sha256).as_bytes(),
    );
    let date = &signature.amz_date[..8];
    let scope = format!("{date}/{}/s3/aws4_request", CTX.region());
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{scope}\n{}",
        signature.amz_date,
        sha256_hex(&canonical)
    );
    let key = derive_signing_key(CTX.secret_key(), date, CTX.region(), "s3");
    let hex = hex_encode(hmac_sha256(key.as_ref(), string_to_sign.as_bytes()).as_ref());
    let (prefix, _) = signature.authorization.rsplit_once("Signature=").unwrap();
    signature.authorization = format!("{prefix}Signature={hex}");
    signature
}

fn authorization_with_bad_signature(authorization: &str) -> String {
    let prefix = authorization
        .split_once("Signature=")
        .map(|(prefix, _)| prefix)
        .expect("authorization header contains Signature");
    format!("{prefix}Signature={}", "0".repeat(64))
}

/// Send a signed PUT with body to the given bucket/key.
fn signed_put(bucket: &str, key: &str, body: &[u8]) -> (u16, String) {
    let path = format!("/{}/{}", bucket, key);
    let body_hash = sha256_hex(body);
    let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
    let url = format!("{}{}", CTX.endpoint(), path);
    let mut resp = agent()
        .put(&url)
        .header("Authorization", &s.authorization)
        .header("x-amz-date", &s.amz_date)
        .header("x-amz-content-sha256", &s.amz_content_sha256)
        .send(body)
        .expect("transport error");
    let status = resp.status().as_u16();
    let body_str = resp.body_mut().read_to_string().unwrap_or_default();
    (status, body_str)
}

fn send_signed_get_with_token(
    path: &str,
    signed: &SignedHeaders,
    token: Option<&str>,
) -> (u16, String) {
    let url = format!("{}{}", CTX.endpoint(), path);
    let request = agent()
        .get(&url)
        .header("Authorization", &signed.authorization)
        .header("x-amz-date", &signed.amz_date)
        .header("x-amz-content-sha256", &signed.amz_content_sha256);
    let request = if let Some(token) = token {
        request.header("x-amz-security-token", token)
    } else {
        request
    };
    let mut response = request.call().expect("transport error");
    let status = response.status().as_u16();
    let body = response.body_mut().read_to_string().unwrap_or_default();
    (status, body)
}

fn signed_put_without_content_length(bucket: &str, key: &str, body: &[u8]) -> (u16, String) {
    let path = format!("/{}/{}", bucket, key);
    let body_hash = sha256_hex(body);
    let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
    let url = format!("{}{}", CTX.endpoint(), path);
    let mut resp = agent()
        .put(&url)
        .header("Authorization", &s.authorization)
        .header("x-amz-date", &s.amz_date)
        .header("x-amz-content-sha256", &s.amz_content_sha256)
        .send_without_content_length(body)
        .expect("transport error");
    let status = resp.status().as_u16();
    let body_str = resp.body_mut().read_to_string().unwrap_or_default();
    (status, body_str)
}

fn signed_get(bucket: &str, key: &str, query: &str) -> (u16, Vec<(String, String)>, String) {
    let path = format!("/{}/{}", bucket, key);
    let url = if query.is_empty() {
        format!("{}{}", CTX.endpoint(), path)
    } else {
        format!("{}{}?{}", CTX.endpoint(), path, query)
    };
    let s = Signer::new("GET", &path)
        .query(query)
        .body_hash(&sha256_hex(b""))
        .sign();
    let mut resp = agent()
        .get(&url)
        .header("Authorization", &s.authorization)
        .header("x-amz-date", &s.amz_date)
        .header("x-amz-content-sha256", &s.amz_content_sha256)
        .call()
        .expect("transport error");
    let status = resp.status().as_u16();
    let headers = resp
        .headers()
        .iter()
        .map(|(name, value)| {
            (
                name.as_str().to_string(),
                value
                    .to_str()
                    .expect("response header is valid utf-8")
                    .to_string(),
            )
        })
        .collect();
    let body = resp.body_mut().read_to_string().unwrap_or_default();
    (status, headers, body)
}

fn response_header(headers: &[(String, String)], name: &str) -> Option<String> {
    headers
        .iter()
        .find(|(header_name, _)| header_name.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.clone())
}

// ── Group 1: Checksum Headers ───────────────────────────────────────────

#[test]
fn test_put_bad_checksum_sha256() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"checksum test body";
        let path = format!("/{}/ckobj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .header(
                "x-amz-checksum-sha256",
                "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
            )
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 403, "expected 403, got {}", status);
        assert_error_code(&rbody, "AccessDenied");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_bad_checksum_crc32() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"crc32 body";
        let path = format!("/{}/ckobj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .header("x-amz-checksum-crc32", "AAAAAAA=")
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 403, "expected 403, got {}", status);
        assert_error_code(&rbody, "AccessDenied");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_bad_checksum_crc32c() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"crc32c body";
        let path = format!("/{}/ckobj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .header("x-amz-checksum-crc32c", "AAAAAAA=")
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 403, "expected 403, got {}", status);
        assert_error_code(&rbody, "AccessDenied");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_bad_checksum_crc64nvme() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"crc64 body";
        let path = format!("/{}/ckobj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .header("x-amz-checksum-crc64nvme", "AAAAAAAAAAA=")
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 403, "expected 403, got {}", status);
        assert_error_code(&rbody, "AccessDenied");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_bad_checksum_sha1() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"sha1 body";
        let path = format!("/{}/ckobj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .header("x-amz-checksum-sha1", "AAAAAAAAAAAAAAAAAAAAAAAAAAA=")
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 403, "expected 403, got {}", status);
        assert_error_code(&rbody, "AccessDenied");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_empty_checksum_sha256() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"empty cksum body";
        let path = format!("/{}/ckobj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .header("x-amz-checksum-sha256", "")
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 403, "expected 403, got {}", status);
        assert_error_code(&rbody, "AccessDenied");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_no_checksum_succeeds() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"no checksum body";
        let (status, _) = signed_put(&bucket, "obj", body);
        assert_eq!(status, 200);
        cleanup(&bucket, &["obj"]).await;
    });
}

#[test]
fn test_put_multiple_checksums() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"multi cksum body";
        let path = format!("/{}/ckobj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .header(
                "x-amz-checksum-sha256",
                "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
            )
            .header("x-amz-checksum-crc32", "AAAAAAA=")
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 403, "expected 403, got {}", status);
        assert_error_code(&rbody, "AccessDenied");
        cleanup(&bucket, &[]).await;
    });
}

// ── Group 2: Content-Type ───────────────────────────────────────────────

#[test]
fn test_put_invalid_content_type() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"content type test";
        let path = format!("/{}/ctobj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .header("Content-Type", "text/plain")
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let _ = resp.body_mut().read_to_string();
        assert_eq!(status, 200);
        cleanup(&bucket, &["ctobj"]).await;
    });
}

#[test]
fn test_put_empty_content_type() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"empty ct body";
        let path = format!("/{}/ctobj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .header("Content-Type", "")
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let _ = resp.body_mut().read_to_string();
        assert_eq!(status, 200);
        cleanup(&bucket, &["ctobj"]).await;
    });
}

#[test]
fn test_put_no_content_type() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"no ct body";
        let (status, _) = signed_put(&bucket, "ctobj", body);
        assert_eq!(status, 200);
        cleanup(&bucket, &["ctobj"]).await;
    });
}

// ── Group 3: Authorization Header ───────────────────────────────────────

#[test]
fn test_authorization_attribute_and_signed_headers_grammar() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let key = "authorization-grammar";
        client
            .put_object()
            .bucket(&bucket)
            .key(key)
            .body(ByteStream::from_static(b"authorization grammar"))
            .send()
            .await
            .unwrap();

        let path = format!("/{bucket}/{key}");
        let signed = Signer::new("GET", &path).body_hash(&sha256_hex(b"")).sign();
        let credential = signed
            .authorization
            .split_once("Credential=")
            .and_then(|(_, rest)| rest.split_once(','))
            .map(|(value, _)| value)
            .unwrap();
        let signed_headers = signed
            .authorization
            .split_once("SignedHeaders=")
            .and_then(|(_, rest)| rest.split_once(','))
            .map(|(value, _)| value)
            .unwrap();
        let signature = signed
            .authorization
            .split_once("Signature=")
            .map(|(_, value)| value)
            .unwrap();

        let cases = vec![
            (
                "unknown attribute",
                signed
                    .authorization
                    .replacen("AWS4-HMAC-SHA256 ", "AWS4-HMAC-SHA256 Foo=bar, ", 1),
            ),
            (
                "duplicate Credential",
                format!("{}, Credential={credential}", signed.authorization),
            ),
            (
                "duplicate SignedHeaders attribute",
                format!("{}, SignedHeaders={signed_headers}", signed.authorization),
            ),
            (
                "duplicate Signature",
                format!("{}, Signature={signature}", signed.authorization),
            ),
            (
                "empty SignedHeaders",
                signed.authorization.replace(signed_headers, ""),
            ),
            (
                "duplicate signed header name",
                signed
                    .authorization
                    .replace(signed_headers, "host;host;x-amz-content-sha256;x-amz-date"),
            ),
            (
                "unsorted signed header names",
                signed
                    .authorization
                    .replace(signed_headers, "x-amz-date;host;x-amz-content-sha256"),
            ),
            (
                "non-lowercase signed header name",
                signed
                    .authorization
                    .replace(signed_headers, "Host;x-amz-content-sha256;x-amz-date"),
            ),
        ];

        let url = format!("{}{}", CTX.endpoint(), path);
        for (case, authorization) in cases {
            let mut response = agent()
                .get(&url)
                .header("Authorization", &authorization)
                .header("x-amz-date", &signed.amz_date)
                .header("x-amz-content-sha256", &signed.amz_content_sha256)
                .call()
                .expect("transport error");
            let status = response.status().as_u16();
            let body = response.body_mut().read_to_string().unwrap_or_default();
            match case {
                "unknown attribute"
                | "duplicate Credential"
                | "duplicate SignedHeaders attribute"
                | "duplicate Signature" => {
                    assert_eq!(status, 400, "{case}: expected 400, got {status}: {body}");
                    assert_error_code(&body, "AuthorizationHeaderMalformed");
                    assert!(
                        body.contains(
                            "<Message>The authorization header is malformed; the authorization header requires three components: Credential, SignedHeaders, and Signature.</Message>"
                        ),
                        "{case}: unexpected error message: {body}"
                    );
                }
                "empty SignedHeaders" => {
                    assert_eq!(status, 400, "{case}: expected 400, got {status}: {body}");
                    assert_error_code(&body, "AuthorizationHeaderMalformed");
                    assert!(
                        body.contains(
                            "<Message>The authorization header is malformed; the authorization component \" SignedHeaders=\" is malformed.</Message>"
                        ),
                        "{case}: unexpected error message: {body}"
                    );
                }
                _ => {
                    assert_eq!(status, 200, "{case}: expected 200, got {status}: {body}");
                    assert_eq!(body, "authorization grammar", "{case}: wrong object body");
                }
            }
        }

        cleanup(&bucket, &[key]).await;
    });
}

#[test]
fn test_put_empty_authorization() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let url = format!("{}/{}/obj", CTX.endpoint(), bucket);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", "")
            .send(b"data" as &[u8])
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 403, "expected 403, got {}", status);
        assert_error_code(&rbody, "AccessDenied");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_no_authorization_private() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let url = format!("{}/{}/obj", CTX.endpoint(), bucket);
        let mut resp = agent()
            .put(&url)
            .send(b"data" as &[u8])
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 403, "expected 403, got {}", status);
        assert_error_code(&rbody, "AccessDenied");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_malformed_authorization() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let url = format!("{}/{}/obj", CTX.endpoint(), bucket);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", "garbage")
            .send(b"data" as &[u8])
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 400, "expected 400, got {}", status);
        assert_error_code(&rbody, "InvalidArgument");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_bucket_put_empty_authorization() {
    s3_tests::run(async {
        let bucket = unique_bucket();
        let url = format!("{}/{}", CTX.endpoint(), bucket);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", "")
            .send(b"" as &[u8])
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 403, "expected 403, got {}", status);
        assert_error_code(&rbody, "AccessDenied");
    });
}

#[test]
fn test_put_wrong_access_key() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"wrong key body";
        let path = format!("/{}/obj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path)
            .access_key("AKIAIOSFODNN7INVALID")
            .body_hash(&body_hash)
            .sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 403, "expected 403, got {}", status);
        assert_error_code(&rbody, "InvalidAccessKeyId");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_wrong_secret_key() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"wrong secret body";
        let path = format!("/{}/obj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path)
            .secret_key("wJalrXUtnFEMI/K7MDENG/bPxRfiCYWRONGKEY000")
            .body_hash(&body_hash)
            .sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 403, "expected 403, got {}", status);
        assert_error_code(&rbody, "SignatureDoesNotMatch");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_missing_content_sha256_header_rejected() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let actual_body = b"body sent without x-amz-content-sha256";
        let path = format!("/{}/obj", bucket);
        let s = Signer::new("PUT", &path)
            .body_hash(&sha256_hex(b""))
            .omit_content_sha256_header()
            .sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .send(actual_body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 400, "expected 400, got {} body: {}", status, rbody);
        assert_error_code(&rbody, "InvalidRequest");
        assert!(
            rbody.contains("Missing required header for this request: x-amz-content-sha256"),
            "expected missing x-amz-content-sha256 message, got: {}",
            rbody
        );
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_content_sha256_header_need_not_be_signed() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;

        for (key, body, payload_hash) in [
            (
                "unsigned-content-sha256-header-hashed-payload",
                b"hashed payload with unsigned hash header".as_slice(),
                sha256_hex(b"hashed payload with unsigned hash header"),
            ),
            (
                "unsigned-content-sha256-header-unsigned-payload",
                b"unsigned payload with unsigned hash header".as_slice(),
                "UNSIGNED-PAYLOAD".to_string(),
            ),
        ] {
            let path = format!("/{bucket}/{key}");
            let signed = Signer::new("PUT", &path)
                .body_hash(&payload_hash)
                .omit_content_sha256_from_signed_headers()
                .sign();
            let url = format!("{}{}", CTX.endpoint(), path);
            let mut response = agent()
                .put(&url)
                .header("Authorization", &signed.authorization)
                .header("x-amz-date", &signed.amz_date)
                .header("x-amz-content-sha256", &signed.amz_content_sha256)
                .send(body)
                .expect("transport error");
            let status = response.status().as_u16();
            let response_body = response.body_mut().read_to_string().unwrap_or_default();
            assert_eq!(
                status, 200,
                "unsigned x-amz-content-sha256 case {key} failed: {response_body}"
            );
        }

        cleanup(
            &bucket,
            &[
                "unsigned-content-sha256-header-hashed-payload",
                "unsigned-content-sha256-header-unsigned-payload",
            ],
        )
        .await;
    });
}

#[test]
fn test_put_unsigned_content_sha256_header_still_binds_canonical_payload_hash() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let key = "unsigned-content-sha256-header-mismatch";
        let path = format!("/{bucket}/{key}");
        let body = b"payload matching the transmitted hash";
        let signed_payload_hash = sha256_hex(b"different payload used while signing");
        let transmitted_payload_hash = sha256_hex(body);
        assert_ne!(signed_payload_hash, transmitted_payload_hash);

        let signed = Signer::new("PUT", &path)
            .body_hash(&signed_payload_hash)
            .omit_content_sha256_from_signed_headers()
            .sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut response = agent()
            .put(&url)
            .header("Authorization", &signed.authorization)
            .header("x-amz-date", &signed.amz_date)
            .header("x-amz-content-sha256", &transmitted_payload_hash)
            .send(body.as_slice())
            .expect("transport error");
        let status = response.status().as_u16();
        let response_body = response.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 403, "expected 403, got {status}: {response_body}");
        assert_error_code(&response_body, "SignatureDoesNotMatch");

        let get_result = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await;
        assert_s3_err_code(&get_result, "NoSuchKey");

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_upload_part_missing_content_sha256_header_rejected() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        let key = "missing-content-sha256-part";
        let actual_body = b"multipart body sent without x-amz-content-sha256";
        let create = client
            .create_multipart_upload()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
        let upload_id = create.upload_id().unwrap().to_string();
        let query = format!(
            "partNumber=1&uploadId={}",
            url::form_urlencoded::byte_serialize(upload_id.as_bytes()).collect::<String>()
        );
        let path = format!("/{bucket}/{key}");
        let url = format!("{}{}?{}", CTX.endpoint(), path, query);
        let signed = Signer::new("PUT", &path)
            .query(&query)
            .body_hash(&sha256_hex(b""))
            .omit_content_sha256_header()
            .sign();
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &signed.authorization)
            .header("x-amz-date", &signed.amz_date)
            .send(actual_body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 400, "expected 400, got {} body: {}", status, rbody);
        assert_error_code(&rbody, "InvalidRequest");
        assert!(
            rbody.contains("Missing required header for this request: x-amz-content-sha256"),
            "expected missing x-amz-content-sha256 message, got: {}",
            rbody
        );
        let _ = client
            .abort_multipart_upload()
            .bucket(&bucket)
            .key(key)
            .upload_id(&upload_id)
            .send()
            .await;
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_get_response_override_headers() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        client
            .put_object()
            .bucket(&bucket)
            .key("obj")
            .body(ByteStream::from_static(b"data"))
            .send()
            .await
            .unwrap();

        let expires = "Mon, 15 Jan 2024 12:30:45 GMT";
        let cases = [
            (
                "response-content-type=text%2Fplain".to_string(),
                "Content-Type",
                "text/plain".to_string(),
            ),
            (
                "response-content-disposition=attachment%3B%20filename%3D%22test.txt%22"
                    .to_string(),
                "Content-Disposition",
                "attachment; filename=\"test.txt\"".to_string(),
            ),
            (
                "response-content-encoding=custom-encoding".to_string(),
                "Content-Encoding",
                "custom-encoding".to_string(),
            ),
            (
                "response-content-language=en-US".to_string(),
                "Content-Language",
                "en-US".to_string(),
            ),
            (
                "response-cache-control=max-age%3D60".to_string(),
                "Cache-Control",
                "max-age=60".to_string(),
            ),
            (
                format!("response-expires={}", uri_encode(expires)),
                "Expires",
                expires.to_string(),
            ),
        ];

        for (query, header_name, expected) in cases {
            let (status, headers, body) = signed_get(&bucket, "obj", &query);
            assert_eq!(status, 200);
            assert_eq!(response_header(&headers, header_name), Some(expected));
            assert_eq!(body, "data");
        }

        cleanup(&bucket, &["obj"]).await;
    });
}

#[test]
fn test_get_invalid_response_override_headers_sanitized_or_ignored() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        client
            .put_object()
            .bucket(&bucket)
            .key("obj")
            .body(ByteStream::from_static(b"data"))
            .send()
            .await
            .unwrap();

        let (status, headers, _body) = signed_get(
            &bucket,
            "obj",
            "response-content-type=text%2Fplain%0D%0AInjected%3A%20x",
        );
        assert_eq!(status, 200);
        assert_eq!(
            response_header(&headers, "Content-Type"),
            Some("text/plain  Injected: x".to_string())
        );
        assert!(response_header(&headers, "Injected").is_none());

        let (status, headers, _body) = signed_get(&bucket, "obj", "response-expires=not-a-date");
        assert_eq!(status, 200);
        assert_eq!(
            response_header(&headers, "Expires"),
            Some("not-a-date".to_string())
        );

        cleanup(&bucket, &["obj"]).await;
    });
}

// ── Group 4: Date Header ────────────────────────────────────────────────

#[test]
fn test_put_sigv4_date_header_alternatives() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let signing_timestamp = amz_date_at(now);

        for (key, signer, date_header, send_amz_date) in [
            (
                "date-only",
                Signer::new("PUT", &format!("/{bucket}/date-only"))
                    .body_hash(&sha256_hex(b"date only"))
                    .at_time(now)
                    .use_date_header(),
                signing_timestamp.as_str(),
                false,
            ),
            (
                "both-dates-agree",
                Signer::new("PUT", &format!("/{bucket}/both-dates-agree"))
                    .body_hash(&sha256_hex(b"both dates agree"))
                    .at_time(now)
                    .header("date", &signing_timestamp),
                signing_timestamp.as_str(),
                true,
            ),
            (
                "x-amz-date-precedes-date",
                Signer::new("PUT", &format!("/{bucket}/x-amz-date-precedes-date"))
                    .body_hash(&sha256_hex(b"x-amz-date precedes date"))
                    .at_time(now)
                    .header("date", "20000101T000000Z"),
                "20000101T000000Z",
                true,
            ),
        ] {
            let body: &[u8] = match key {
                "date-only" => b"date only",
                "both-dates-agree" => b"both dates agree",
                "x-amz-date-precedes-date" => b"x-amz-date precedes date",
                _ => unreachable!(),
            };
            let path = format!("/{bucket}/{key}");
            let signed = signer.sign();
            let url = format!("{}{}", CTX.endpoint(), path);
            let request = agent()
                .put(&url)
                .header("Authorization", &signed.authorization)
                .header("Date", date_header)
                .header("x-amz-content-sha256", &signed.amz_content_sha256);
            let mut response = if send_amz_date {
                request.header("x-amz-date", &signed.amz_date).send(body)
            } else {
                request.send(body)
            }
            .expect("transport error");
            let status = response.status().as_u16();
            let response_body = response.body_mut().read_to_string().unwrap_or_default();
            assert_eq!(
                status, 200,
                "SigV4 date-header case {key} failed: {response_body}"
            );
        }

        cleanup(
            &bucket,
            &["date-only", "both-dates-agree", "x-amz-date-precedes-date"],
        )
        .await;
    });
}

#[test]
fn test_put_date_skew_past() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"skew past body";
        let path = format!("/{}/obj", bucket);
        let body_hash = sha256_hex(body);
        // 20 minutes in the past
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let skewed = now - 20 * 60;
        let s = Signer::new("PUT", &path)
            .body_hash(&body_hash)
            .at_time(skewed)
            .sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 403, "expected 403, got {}", status);
        assert_error_code(&rbody, "RequestTimeTooSkewed");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_date_skew_future() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"skew future body";
        let path = format!("/{}/obj", bucket);
        let body_hash = sha256_hex(body);
        // 20 minutes in the future
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let skewed = now + 20 * 60;
        let s = Signer::new("PUT", &path)
            .body_hash(&body_hash)
            .at_time(skewed)
            .sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 403, "expected 403, got {}", status);
        assert_error_code(&rbody, "RequestTimeTooSkewed");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_header_sigv4_clock_skew_stable_margins() {
    s3_tests::run(async {
        const ACCEPTED_MARGIN_SECS: u64 = 5 * 60;
        const REJECTED_MARGIN_SECS: u64 = 20 * 60;

        let bucket = setup_bucket().await;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let cases = [
            ("past-inside", now - ACCEPTED_MARGIN_SECS, 200, None),
            ("future-inside", now + ACCEPTED_MARGIN_SECS, 200, None),
            (
                "past-outside",
                now - REJECTED_MARGIN_SECS,
                403,
                Some("RequestTimeTooSkewed"),
            ),
            (
                "future-outside",
                now + REJECTED_MARGIN_SECS,
                403,
                Some("RequestTimeTooSkewed"),
            ),
        ];

        for (key, timestamp, expected_status, expected_error) in cases {
            let body = format!("stable clock-skew margin: {key}");
            let path = format!("/{bucket}/{key}");
            let signed = Signer::new("PUT", &path)
                .body_hash(&sha256_hex(body.as_bytes()))
                .at_time(timestamp)
                .sign();
            let url = format!("{}{}", CTX.endpoint(), path);
            let mut response = agent()
                .put(&url)
                .header("Authorization", &signed.authorization)
                .header("x-amz-date", &signed.amz_date)
                .header("x-amz-content-sha256", &signed.amz_content_sha256)
                .send(body.as_bytes())
                .expect("transport error");
            let status = response.status().as_u16();
            let response_body = response.body_mut().read_to_string().unwrap_or_default();
            assert_eq!(
                status, expected_status,
                "clock-skew case {key}: expected {expected_status}, got {status}: {response_body}"
            );
            if let Some(code) = expected_error {
                assert_error_code(&response_body, code);
            }
        }

        cleanup(&bucket, &["past-inside", "future-inside"]).await;
    });
}

#[test]
fn test_put_date_tampered() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"tampered date body";
        let path = format!("/{}/obj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        // Send a different x-amz-date than what was signed
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", "20200101T000000Z")
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 403, "expected 403, got {}", status);
        assert_error_code(&rbody, "RequestTimeTooSkewed");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_date_missing_signed() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"missing date body";
        let path = format!("/{}/obj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        // Strip x-amz-date entirely — auth header declares it as signed
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 403, "expected 403, got {}", status);
        assert_error_code(&rbody, "AccessDenied");
        cleanup(&bucket, &[]).await;
    });
}

// ── Group 5: User-Agent ─────────────────────────────────────────────────

#[test]
fn test_put_empty_user_agent() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"empty ua body";
        let path = format!("/{}/obj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .header("User-Agent", "")
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let _ = resp.body_mut().read_to_string();
        assert_eq!(status, 200);
        cleanup(&bucket, &["obj"]).await;
    });
}

#[test]
fn test_put_no_user_agent() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"no ua body";
        let (status, _) = signed_put(&bucket, "obj", body);
        assert_eq!(status, 200);
        cleanup(&bucket, &["obj"]).await;
    });
}

// ── Group 6: Expect Header ──────────────────────────────────────────────

#[test]
fn test_put_expect_100_continue() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"expect body";
        let path = format!("/{}/obj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .header("Expect", "100-continue")
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let _ = resp.body_mut().read_to_string();
        assert_eq!(status, 200);
        cleanup(&bucket, &["obj"]).await;
    });
}

#[test]
fn test_put_expect_empty() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"expect empty body";
        let path = format!("/{}/obj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .header("Expect", "")
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let _ = resp.body_mut().read_to_string();
        assert_eq!(status, 200);
        cleanup(&bucket, &["obj"]).await;
    });
}

#[test]
fn test_put_expect_garbage() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"expect garbage body";
        let path = format!("/{}/obj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .header("Expect", "garbage")
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let _ = resp.body_mut().read_to_string();
        // AWS ignores unknown Expect values and processes the request normally
        assert_eq!(status, 200, "expected 200, got {}", status);
        // Object may have been created if status was 200
        cleanup(&bucket, &["obj"]).await;
    });
}

// ── Group 8: Payload Integrity ──────────────────────────────────────────

#[test]
fn test_put_body_sha256_mismatch() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let signed_body = b"the body that was signed";
        let actual_body = b"different body content";
        let path = format!("/{}/obj", bucket);
        let body_hash = sha256_hex(signed_body);
        // Sign with hash of signed_body
        let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        // But send actual_body — signature was for signed_body
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .send(actual_body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        // Body doesn't match x-amz-content-sha256 → 400
        assert_eq!(status, 400, "expected 400, got {}", status);
        let actual_hash = sha256_hex(actual_body);
        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <Error><Code>XAmzContentSHA256Mismatch</Code>\
             <Message>The provided 'x-amz-content-sha256' header does not match what was computed.</Message>\
             <ClientComputedContentSHA256>{body_hash}</ClientComputedContentSHA256>\
             <S3ComputedContentSHA256>{actual_hash}</S3ComputedContentSHA256>\
             <RequestId>{{request_id}}</RequestId><HostId>{{host_id}}</HostId></Error>"
        );
        s3_tests::shape::assert_status_and_body(
            "PUT payload hash",
            status,
            &rbody,
            &shape().status(400).body(xml),
        );
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_content_sha256_mismatch() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"the actual body";
        let path = format!("/{}/obj", bucket);
        // Claim a hash that doesn't match the body, but sign using that claimed hash
        // so the signature itself is valid (the credential check passes).
        let fake_hash = sha256_hex(b"some other data");
        let s = Signer::new("PUT", &path).body_hash(&fake_hash).sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 400, "expected 400, got {}", status);
        assert_error_code(&rbody, "XAmzContentSHA256Mismatch");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_unsigned_payload() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"unsigned payload body";
        let path = format!("/{}/obj", bucket);
        let s = Signer::new("PUT", &path)
            .body_hash("UNSIGNED-PAYLOAD")
            .sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let _ = resp.body_mut().read_to_string();
        assert_eq!(status, 200);
        cleanup(&bucket, &["obj"]).await;
    });
}

#[test]
fn test_put_empty_body() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let (status, _) = signed_put(&bucket, "obj", b"");
        assert_eq!(status, 200);
        cleanup(&bucket, &["obj"]).await;
    });
}

#[test]
fn test_put_empty_body_without_content_length_rejected() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let (status, body) = signed_put_without_content_length(&bucket, "obj", b"");
        assert_eq!(
            status, 411,
            "expected MissingContentLength for PutObject without Content-Length, got {status}: {body}"
        );
        assert_error_code(&body, "MissingContentLength");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_get_unsigned_payload() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let client = CTX.client();
        client
            .put_object()
            .bucket(&bucket)
            .key("obj")
            .body(ByteStream::from_static(b"data"))
            .send()
            .await
            .unwrap();

        let path = format!("/{}/obj", bucket);
        let s = Signer::new("GET", &path)
            .body_hash("UNSIGNED-PAYLOAD")
            .sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .get(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
            .call()
            .expect("transport error");
        let status = resp.status().as_u16();
        let data = resp.body_mut().read_to_vec().unwrap();
        assert_eq!(status, 200);
        assert_eq!(&data[..], b"data");
        cleanup(&bucket, &["obj"]).await;
    });
}

// ── Group 9: Malformed SigV4 ────────────────────────────────────────────

#[test]
fn test_put_wrong_algorithm() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"wrong algo body";
        let path = format!("/{}/obj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
        // Replace the algorithm in the Authorization header
        let bad_auth = s
            .authorization
            .replace("AWS4-HMAC-SHA256", "AWS4-HMAC-SHA512");
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &bad_auth)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 400, "expected 400, got {}", status);
        assert_error_code(&rbody, "InvalidArgument");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_missing_credential() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let url = format!("{}/{}/obj", CTX.endpoint(), bucket);
        let auth =
            "AWS4-HMAC-SHA256 SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=abc123";
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let (y, m, d) = days_to_ymd(now / 86400);
        let secs_today = now % 86400;
        let (hh, mm, ss) = (secs_today / 3600, (secs_today % 3600) / 60, secs_today % 60);
        let amz_date = format!("{:04}{:02}{:02}T{:02}{:02}{:02}Z", y, m, d, hh, mm, ss);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", auth)
            .header("x-amz-date", &amz_date)
            .header("x-amz-content-sha256", sha256_hex(b"data"))
            .send(b"data" as &[u8])
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 400, "expected 400, got {}", status);
        assert_error_code(&rbody, "AuthorizationHeaderMalformed");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_missing_signature() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let url = format!("{}/{}/obj", CTX.endpoint(), bucket);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let (y, m, d) = days_to_ymd(now / 86400);
        let secs_today = now % 86400;
        let (hh, mm, ss) = (secs_today / 3600, (secs_today % 3600) / 60, secs_today % 60);
        let short_date = format!("{:04}{:02}{:02}", y, m, d);
        let amz_date = format!("{}T{:02}{:02}{:02}Z", short_date, hh, mm, ss);
        let cred = format!(
            "{}/{}/{}/s3/aws4_request",
            CTX.access_key(),
            short_date,
            CTX.region()
        );
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={}, SignedHeaders=host;x-amz-content-sha256;x-amz-date",
            cred
        );
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &auth)
            .header("x-amz-date", &amz_date)
            .header("x-amz-content-sha256", sha256_hex(b"data"))
            .send(b"data" as &[u8])
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 400, "expected 400, got {}", status);
        assert_error_code(&rbody, "AuthorizationHeaderMalformed");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_bad_credential_scope() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let url = format!("{}/{}/obj", CTX.endpoint(), bucket);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let (y, m, d) = days_to_ymd(now / 86400);
        let secs_today = now % 86400;
        let (hh, mm, ss) = (secs_today / 3600, (secs_today % 3600) / 60, secs_today % 60);
        let short_date = format!("{:04}{:02}{:02}", y, m, d);
        let amz_date = format!("{}T{:02}{:02}{:02}Z", short_date, hh, mm, ss);
        // Credential with wrong part count (only 3 parts instead of 5)
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={}/{}/bad, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=abc123",
            CTX.access_key(),
            short_date,
        );
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &auth)
            .header("x-amz-date", &amz_date)
            .header("x-amz-content-sha256", sha256_hex(b"data"))
            .send(b"data" as &[u8])
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 400, "expected 400, got {}", status);
        assert_error_code(&rbody, "AuthorizationHeaderMalformed");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_wrong_region() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let wrong_region = if CTX.region() == "us-east-1" {
            "us-west-2"
        } else {
            "us-east-1"
        };
        let response = s3_tests::send_signed_request_with_credentials(
            "GET",
            &format!("{}/{}", CTX.endpoint(), bucket),
            b"",
            std::iter::empty::<(&str, &str)>(),
            SignedRequestCredentials {
                access_key: CTX.access_key(),
                secret_key: CTX.secret_key(),
                region: wrong_region,
                tls_ca_pem: CTX.tls_ca_pem(),
            },
        );
        let expected_message = format!(
            "The authorization header is malformed; the region '{wrong_region}' is wrong; \
             expecting '{}'",
            CTX.region()
        );
        assert_shape(
            "GetBucket wrong signing region",
            &response,
            &shape()
                .status(400)
                .headers(error_response_headers())
                .header("x-amz-bucket-region", CTX.region())
                .body(expected_error::with_region(
                    "AuthorizationHeaderMalformed",
                    &expected_message,
                    CTX.region(),
                )),
        );
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_header_sigv4_unknown_key_wrong_region_bucket_existence_precedence() {
    s3_tests::run(async {
        let existing_bucket = setup_bucket().await;
        let missing_bucket = unique_bucket();
        let wrong_region = if CTX.region() == "us-east-1" {
            "us-west-2"
        } else {
            "us-east-1"
        };
        let credentials = SignedRequestCredentials {
            access_key: "AKIAIOSFODNN7INVALID",
            secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYWRONGKEY000",
            region: wrong_region,
            tls_ca_pem: CTX.tls_ca_pem(),
        };
        let expected_message = format!(
            "The authorization header is malformed; the region '{wrong_region}' is wrong; \
             expecting '{}'",
            CTX.region()
        );

        for (label, bucket, expect_region_header) in [
            ("existing bucket", existing_bucket.as_str(), true),
            ("missing bucket", missing_bucket.as_str(), false),
        ] {
            let response = s3_tests::send_signed_request_with_credentials(
                "GET",
                &format!("{}/{}", CTX.endpoint(), bucket),
                b"",
                std::iter::empty::<(&str, &str)>(),
                credentials,
            );
            let mut expected = shape().status(400).headers(error_response_headers()).body(
                expected_error::with_region(
                    "AuthorizationHeaderMalformed",
                    &expected_message,
                    CTX.region(),
                ),
            );
            if expect_region_header {
                expected = expected.header("x-amz-bucket-region", CTX.region());
            }
            assert_shape(
                &format!("unknown-key wrong-region GetBucket for {label}"),
                &response,
                &expected,
            );
        }

        cleanup(&existing_bucket, &[]).await;
    });
}

#[test]
fn test_missing_account_regional_bucket_wrong_region_returns_header_malformed() {
    s3_tests::run(async {
        let bucket = unique_account_regional_bucket();
        let path = format!("/{bucket}");
        let wrong_region = if CTX.region() == "us-east-1" {
            "us-west-2"
        } else {
            "us-east-1"
        };
        let s = Signer::new("GET", &path)
            .body_hash(&sha256_hex(b""))
            .region(wrong_region)
            .sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .get(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .call()
            .expect("transport error");
        let status = resp.status().as_u16();
        let bucket_region = resp
            .headers()
            .get("x-amz-bucket-region")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let body = resp.body_mut().read_to_string().unwrap();

        assert_eq!(status, 400, "expected 400, got {status}: {body}");
        assert_error_code(&body, "AuthorizationHeaderMalformed");
        assert_eq!(bucket_region.as_deref(), Some(CTX.region()));
        assert!(
            body.contains(&format!(
                "<Message>The authorization header is malformed; the region '{wrong_region}' is wrong; expecting '{}'</Message>",
                CTX.region()
            )),
            "expected wrong-region credential message, got: {body}"
        );
        assert!(
            body.contains(&format!("<Region>{}</Region>", CTX.region())),
            "expected Region element, got: {body}"
        );
        assert!(
            body.contains("<RequestId>") && body.contains("<HostId>"),
            "expected RequestId and HostId, got: {body}"
        );
        assert!(
            !body.contains("<Resource>"),
            "did not expect Resource element, got: {body}"
        );
    });
}

#[test]
fn test_missing_account_regional_bucket_wrong_region_hint_depends_on_route() {
    s3_tests::run(async {
        let bucket = unique_account_regional_bucket();
        let wrong_region = if CTX.region() == "us-east-1" {
            "us-west-2"
        } else {
            "us-east-1"
        };
        for (method, object_path) in [("GET", false), ("GET", true), ("PUT", true)] {
            for origin in [None, Some("https://example.com")] {
                let path = if object_path {
                    format!("/{bucket}/probe")
                } else {
                    format!("/{bucket}")
                };
                let signed = Signer::new(method, &path)
                    .body_hash(&sha256_hex(b""))
                    .region(wrong_region)
                    .sign();
                let url = format!("{}{}", CTX.endpoint(), path);
                let mut request = match method {
                    "GET" => agent().get(&url),
                    "PUT" => agent().put(&url),
                    _ => unreachable!(),
                }
                .header("Authorization", &signed.authorization)
                .header("x-amz-date", &signed.amz_date)
                .header("x-amz-content-sha256", &signed.amz_content_sha256);
                if let Some(origin) = origin {
                    request = request.header("Origin", origin);
                }
                let mut response = if method == "GET" {
                    request.call().expect("GET transport error")
                } else {
                    request.send(b"").expect("PUT transport error")
                };
                let status = response.status().as_u16();
                let region_hint = response
                    .headers()
                    .get("x-amz-bucket-region")
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_string);
                let cors = response
                    .headers()
                    .get("access-control-allow-origin")
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_string);
                let body = response.body_mut().read_to_string().unwrap();
                assert_eq!(status, 400, "{method} {origin:?}: {body}");
                assert_error_code(&body, "AuthorizationHeaderMalformed");
                assert_eq!(
                    region_hint.as_deref(),
                    (!object_path).then_some(CTX.region()),
                    "{method} object_path={object_path} origin={origin:?}"
                );
                assert_eq!(cors, None, "{method} {origin:?}");
            }
        }
    });
}

#[test]
fn test_put_object_wrong_region_includes_region_hint() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"wrong region body";
        let path = format!("/{bucket}/obj");
        let wrong_region = if CTX.region() == "us-east-1" {
            "us-west-2"
        } else {
            "us-east-1"
        };
        let signer = Signer::new("PUT", &path)
            .body_hash(&sha256_hex(body))
            .region(wrong_region)
            .sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &signer.authorization)
            .header("x-amz-date", &signer.amz_date)
            .header("x-amz-content-sha256", &signer.amz_content_sha256)
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 400, "expected 400, got {}", status);
        assert_error_code(&rbody, "AuthorizationHeaderMalformed");
        assert!(rbody.contains(&format!("<Region>{}</Region>", CTX.region())));
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_head_bucket_returns_bucket_region_header() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let path = format!("/{bucket}");
        let s = Signer::new("HEAD", &path)
            .body_hash(&sha256_hex(b""))
            .sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let response = agent()
            .head(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .call()
            .expect("transport error");
        assert_eq!(response.status().as_u16(), 200);
        let bucket_region = response
            .headers()
            .get("x-amz-bucket-region")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        assert_eq!(bucket_region.as_deref(), Some(CTX.region()));
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_wrong_service() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"wrong service body";
        let path = format!("/{}/obj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path)
            .body_hash(&body_hash)
            .service("iam")
            .sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 400, "expected 400, got {}", status);
        assert_error_code(&rbody, "AuthorizationHeaderMalformed");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_sigv2_rejected_in_region_that_requires_sigv4() {
    s3_tests::run(async {
        if !sigv2_unsupported_in_region(CTX.region()) {
            return;
        }
        let bucket = setup_bucket().await;
        let url = format!("{}/{}", CTX.endpoint(), bucket);
        let date = current_http_date();
        let mut resp = agent()
            .get(&url)
            .header("Authorization", sigv2_authorization(&bucket, &date))
            .header("Date", &date)
            .call()
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 400, "expected 400, got {}", status);
        assert_error_code(&rbody, "InvalidRequest");
        assert!(rbody.contains(
            "The authorization mechanism you have provided is not supported. Please use AWS4-HMAC-SHA256."
        ));
        cleanup(&bucket, &[]).await;
    });
}

fn invalid_token_body() -> String {
    expected_error::invalid_token(
        "The provided token is malformed or otherwise invalid.",
        "bad-token-causes-400",
    )
}

#[test]
fn test_unexpected_security_token_on_static_credentials_returns_bad_request() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let key = "token-check.txt";
        let put = signed_put(&bucket, key, b"token check body");
        assert_eq!(put.0, 200, "expected setup PUT to succeed, got {}", put.0);

        let response = s3_tests::raw_object_with(
            "GET",
            &bucket,
            key,
            b"",
            &[("x-amz-security-token", "bad-token-causes-400")],
        );
        // Object-scoped requests do not reveal the bucket region on token
        // errors; only bucket-scoped requests to existing buckets do (see
        // the bucket-level test below).
        assert_shape(
            "GetObject with unexpected security token",
            &response,
            &shape()
                .status(400)
                .headers(error_response_headers())
                .body(invalid_token_body()),
        );

        cleanup(&bucket, &[key]).await;
    });
}

#[test]
fn test_unexpected_security_token_on_bucket_request_includes_bucket_region() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;

        let response = s3_tests::send_signed_request(
            "GET",
            &format!("{}/{}", CTX.endpoint(), bucket),
            b"",
            [("x-amz-security-token", "bad-token-causes-400")],
        );
        assert_shape(
            "GetBucket with unexpected security token",
            &response,
            &shape()
                .status(400)
                .headers(error_response_headers())
                .header("x-amz-bucket-region", CTX.region())
                .body(invalid_token_body()),
        );

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_header_sigv4_bad_signature_with_unexpected_security_token_reports_signature_mismatch() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let key = "bad-signature-token-check.txt";
        let put = signed_put(&bucket, key, b"token ordering body");
        assert_eq!(put.0, 200, "expected setup PUT to succeed, got {}", put.0);

        let token = "bad-signature-token-check";
        let path = format!("/{bucket}/{key}");
        let signed = Signer::new("GET", &path)
            .body_hash(&sha256_hex(b""))
            .header("x-amz-security-token", token)
            .sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut response = agent()
            .get(&url)
            .header(
                "Authorization",
                authorization_with_bad_signature(&signed.authorization),
            )
            .header("x-amz-date", &signed.amz_date)
            .header("x-amz-content-sha256", &signed.amz_content_sha256)
            .header("x-amz-security-token", token)
            .call()
            .expect("transport error");
        let status = response.status().as_u16();
        let body = response.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 403, "expected 403, got {status}: {body}");
        assert_error_code(&body, "SignatureDoesNotMatch");

        cleanup(&bucket, &[key]).await;
    });
}

#[test]
fn test_header_sigv4_error_precedence_cross_product() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let path = format!("/{bucket}");
        let token = "static-credential-unexpected-token";
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let skewed = now - 20 * 60;
        let wrong_region = if CTX.region() == "us-east-1" {
            "us-west-2"
        } else {
            "us-east-1"
        };
        let unknown_access_key = "AKIAIOSFODNN7INVALID";
        let wrong_secret = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYWRONGKEY000";
        let empty_hash = sha256_hex(b"");

        let cases = vec![
            (
                "skew precedes bad scope, unknown credentials, signature, and token",
                Signer::new("GET", &path)
                    .access_key(unknown_access_key)
                    .secret_key(wrong_secret)
                    .region(wrong_region)
                    .body_hash(&empty_hash)
                    .header("x-amz-security-token", token)
                    .at_time(skewed)
                    .sign(),
                403,
                "RequestTimeTooSkewed",
            ),
            (
                "bad scope precedes unknown credentials, signature, and token",
                Signer::new("GET", &path)
                    .access_key(unknown_access_key)
                    .secret_key(wrong_secret)
                    .region(wrong_region)
                    .body_hash(&empty_hash)
                    .header("x-amz-security-token", token)
                    .sign(),
                400,
                "AuthorizationHeaderMalformed",
            ),
            (
                "skew precedes unknown credentials, signature, and token",
                Signer::new("GET", &path)
                    .access_key(unknown_access_key)
                    .secret_key(wrong_secret)
                    .body_hash(&empty_hash)
                    .header("x-amz-security-token", token)
                    .at_time(skewed)
                    .sign(),
                403,
                "RequestTimeTooSkewed",
            ),
            (
                "unknown credentials precede signature and token",
                Signer::new("GET", &path)
                    .access_key(unknown_access_key)
                    .secret_key(wrong_secret)
                    .body_hash(&empty_hash)
                    .header("x-amz-security-token", token)
                    .sign(),
                403,
                "InvalidAccessKeyId",
            ),
            (
                "bad signature precedes token",
                Signer::new("GET", &path)
                    .secret_key(wrong_secret)
                    .body_hash(&empty_hash)
                    .header("x-amz-security-token", token)
                    .sign(),
                403,
                "SignatureDoesNotMatch",
            ),
            (
                "token is checked after a valid signature",
                Signer::new("GET", &path)
                    .body_hash(&empty_hash)
                    .header("x-amz-security-token", token)
                    .sign(),
                400,
                "InvalidToken",
            ),
        ];

        for (case, signed, expected_status, expected_code) in cases {
            let (status, body) = send_signed_get_with_token(&path, &signed, Some(token));
            assert_eq!(
                status, expected_status,
                "{case}: expected {expected_status}, got {status}: {body}"
            );
            assert_error_code(&body, expected_code);
        }

        cleanup(&bucket, &[]).await;
    });
}

// ── Group: request.rs error paths ──────────────────────────────────────

#[test]
fn test_routing_bucket_rejection_shapes() {
    let unique = unique_bucket();
    let underscored = unique.replacen('-', "_", 1);
    let uppercase = unique.to_ascii_uppercase();
    let trailing_hyphen = format!("{unique}-");
    let long_lookup = "a".repeat(255);
    let overlong = "a".repeat(256);
    for (method, path, status, code, detail) in [
        (
            "GET",
            "/ab/key".to_string(),
            400,
            "InvalidBucketName",
            "<BucketName>ab</BucketName>".to_string(),
        ),
        (
            "PUT",
            "/ab/key".to_string(),
            400,
            "InvalidBucketName",
            "<BucketName>ab</BucketName>".to_string(),
        ),
        (
            "GET",
            format!("/{underscored}/key"),
            404,
            "NoSuchBucket",
            format!("<BucketName>{underscored}</BucketName>"),
        ),
        (
            "GET",
            format!("/{uppercase}/key"),
            404,
            "NoSuchBucket",
            format!("<BucketName>{uppercase}</BucketName>"),
        ),
        (
            "PUT",
            format!("/{underscored}"),
            400,
            "InvalidBucketName",
            format!("<BucketName>{underscored}</BucketName>"),
        ),
        (
            "GET",
            "/abc%40def/key".to_string(),
            400,
            "InvalidBucketName",
            "<BucketName>abc@def</BucketName>".to_string(),
        ),
        (
            "GET",
            "/AB/key".to_string(),
            400,
            "InvalidBucketName",
            "<BucketName>AB</BucketName>".to_string(),
        ),
        (
            "GET",
            "/a_/key".to_string(),
            400,
            "InvalidBucketName",
            "<BucketName>a_</BucketName>".to_string(),
        ),
        (
            "GET",
            "/ab_@/key".to_string(),
            400,
            "InvalidBucketName",
            "<BucketName>ab_@</BucketName>".to_string(),
        ),
        (
            "GET",
            "/ab..cd/key".to_string(),
            404,
            "NoSuchBucket",
            "<BucketName>ab..cd</BucketName>".to_string(),
        ),
        (
            "GET",
            format!("/{trailing_hyphen}/key"),
            404,
            "NoSuchBucket",
            format!("<BucketName>{trailing_hyphen}</BucketName>"),
        ),
        (
            "GET",
            format!("/{long_lookup}/key"),
            404,
            "NoSuchBucket",
            format!("<BucketName>{long_lookup}</BucketName>"),
        ),
        (
            "GET",
            format!("/{overlong}/key"),
            400,
            "InvalidBucketName",
            format!("<BucketName>{overlong}</BucketName>"),
        ),
        (
            "GET",
            "/abc%22def/key".to_string(),
            400,
            "InvalidBucketName",
            "<BucketName>abc\"def</BucketName>".to_string(),
        ),
        (
            "GET",
            "/abc%01def/key".to_string(),
            400,
            "InvalidBucketName",
            "<BucketName>abc&#1;def</BucketName>".to_string(),
        ),
        (
            "GET",
            "/abc%1Fdef/key".to_string(),
            400,
            "InvalidBucketName",
            "<BucketName>abc&#31;def</BucketName>".to_string(),
        ),
    ] {
        let (actual, body) = raw_signed_request(method, &path, b"");
        assert_eq!(actual, status, "{method} {path}: {body}");
        assert!(
            body.contains(&format!("<Code>{code}</Code>")),
            "{method} {path}: {body}"
        );
        assert!(body.contains(&detail), "{method} {path}: {body}");
        assert!(body.contains("<HostId>"), "{method} {path}: {body}");
        assert!(!body.contains("<Resource>"), "{method} {path}: {body}");
    }
}

#[test]
fn test_routing_historical_lookup_name_classification() {
    let unique = unique_bucket();
    for (name, code) in [
        (unique.to_ascii_uppercase(), "NoSuchBucket"),
        (unique.replacen('-', "_", 1), "NoSuchBucket"),
        ("a".repeat(255), "NoSuchBucket"),
        ("AB".to_string(), "InvalidBucketName"),
    ] {
        let path = format!("/{name}/key");
        let (status, body) = raw_signed_request("GET", &path, b"");
        assert_eq!(
            status,
            if code == "NoSuchBucket" { 404 } else { 400 },
            "{path}: {body}"
        );
        assert!(
            body.contains(&format!("<Code>{code}</Code>")),
            "{path}: {body}"
        );
    }
}

#[test]
fn test_routing_key_length_and_leading_slashes() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let missing_bucket = unique_bucket();
        let key = "x".repeat(1025);
        for method in ["GET", "PUT"] {
            for (target, status, code) in [
                (bucket.as_str(), 400, "KeyTooLongError"),
                (missing_bucket.as_str(), 404, "NoSuchBucket"),
            ] {
                let path = format!("/{target}/{key}");
                let (actual, body) = raw_signed_request(method, &path, b"");
                assert_eq!(actual, status, "{method} {path}: {body}");
                assert!(
                    body.contains(&format!("<Code>{code}</Code>")),
                    "{method} {path}: {body}"
                );
            }
        }

        let path = format!("/{bucket}/key");
        let (put_status, put_body) = raw_signed_request("PUT", &path, b"slash-object");
        assert_eq!(put_status, 200, "{put_body}");
        let (double_status, double_body) =
            raw_signed_request("GET", &format!("//{bucket}/key"), b"");
        assert_eq!(double_status, 200, "{double_body}");
        assert_eq!(double_body, "slash-object");
        let (triple_status, triple_body) =
            raw_signed_request("GET", &format!("///{bucket}/key"), b"");
        assert_eq!(triple_status, 400, "{triple_body}");
        assert!(
            triple_body.contains("<Code>InvalidBucketName</Code>"),
            "{triple_body}"
        );
        assert!(
            triple_body.contains("<BucketName></BucketName>"),
            "{triple_body}"
        );
        let (key_slash_status, key_slash_body) =
            raw_signed_request("GET", &format!("/{bucket}//key"), b"");
        assert_eq!(key_slash_status, 404, "{key_slash_body}");
        assert!(
            key_slash_body.contains("<Code>NoSuchKey</Code>"),
            "{key_slash_body}"
        );
        cleanup(&bucket, &["key"]).await;
    });
}

#[test]
fn test_routing_oversized_key_connection_closure() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let missing = unique_bucket();
        let key = "x".repeat(1025);
        for method in ["GET", "PUT", "HEAD"] {
            for origin in [None, Some("https://example.com")] {
                let headers = origin.into_iter().map(|value| ("Origin", value));
                for (name, status, close) in
                    [(bucket.as_str(), 400, true), (missing.as_str(), 404, false)]
                {
                    let response = send_signed_request(
                        method,
                        &format!("{}/{name}/{key}", CTX.endpoint()),
                        b"",
                        headers.clone(),
                    );
                    assert_eq!(
                        response.status, status,
                        "{method} {name} {origin:?}: {}",
                        response.body
                    );
                    assert_eq!(
                        s3_tests::raw_response_header(&response, "connection") == Some("close"),
                        close,
                        "{method} {name} {origin:?}: {response:?}"
                    );
                }
            }
        }
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_routing_object_rejection_shapes() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        for method in ["GET", "PUT"] {
            let path = format!("/{bucket}/bad%80key");
            let (status, body) = raw_signed_request(method, &path, b"");
            assert_eq!(status, 400, "{method}: {body}");
            assert!(body.contains("<Code>InvalidURI</Code>"), "{method}: {body}");
            assert!(
                body.contains(&format!("<URI>{path}</URI>")),
                "{method}: {body}"
            );
            assert!(body.contains("<HostId>"), "{method}: {body}");
            assert!(!body.contains("<Resource>"), "{method}: {body}");

            let response = send_signed_request(
                method,
                &format!("{}/{bucket}/bad%00key", CTX.endpoint()),
                b"",
                std::iter::empty::<(&str, &str)>(),
            );
            assert_eq!(response.status, 400, "{method}: {}", response.body);
            assert!(response.body.is_empty(), "{method}: {}", response.body);
            for (name, value) in [("content-length", "0"), ("connection", "close")] {
                assert!(
                    response
                        .headers
                        .iter()
                        .any(
                            |(actual_name, actual_value)| actual_name.eq_ignore_ascii_case(name)
                                && actual_value == value
                        ),
                    "{method}: missing {name}: {response:?}"
                );
            }
            for name in ["x-amz-request-id", "x-amz-id-2"] {
                assert!(
                    response
                        .headers
                        .iter()
                        .any(
                            |(actual_name, value)| actual_name.eq_ignore_ascii_case(name)
                                && !value.is_empty()
                        ),
                    "{method}: missing {name}: {response:?}"
                );
            }
        }
        let response = send_signed_request(
            "POST",
            &format!("{}/{bucket}/key", CTX.endpoint()),
            b"",
            std::iter::empty::<(&str, &str)>(),
        );
        assert_eq!(response.status, 405, "{}", response.body);
        assert!(
            response
                .body
                .contains("<Method>POST</Method><ResourceType>OBJECT</ResourceType>"),
            "{}",
            response.body
        );
        assert!(response.body.contains("<HostId>"), "{}", response.body);
        assert!(
            response
                .headers
                .iter()
                .any(|(name, value)| name.eq_ignore_ascii_case("allow")
                    && value == "HEAD, DELETE, GET, PUT"),
            "{:?}",
            response.headers
        );
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_routing_precedence_and_connection_closure() {
    let endpoint = CTX.endpoint();
    let invalid_bucket = send_signed_request(
        "GET",
        &format!("{endpoint}/ab/key"),
        b"",
        std::iter::empty::<(&str, &str)>(),
    );
    assert_eq!(invalid_bucket.status, 400, "{invalid_bucket:?}");
    assert!(invalid_bucket
        .body
        .contains("<Code>InvalidBucketName</Code>"));
    assert!(invalid_bucket
        .headers
        .iter()
        .any(|(name, value)| name.eq_ignore_ascii_case("connection") && value == "close"));

    let invalid_uri = send_signed_request(
        "GET",
        &format!("{endpoint}/bucket/bad%80key"),
        b"",
        std::iter::empty::<(&str, &str)>(),
    );
    assert_eq!(invalid_uri.status, 400, "{invalid_uri:?}");
    assert!(invalid_uri.body.contains("<Code>InvalidURI</Code>"));
    assert!(invalid_uri
        .headers
        .iter()
        .any(|(name, value)| name.eq_ignore_ascii_case("connection") && value == "close"));

    let (_, key_before_bucket) = raw_signed_request("GET", "/ab/bad%80", b"");
    assert!(
        key_before_bucket.contains("<Code>InvalidURI</Code>"),
        "{key_before_bucket}"
    );
    for path in [
        "/ab/bad%00%80".to_string(),
        "/ab%00/bad%80".to_string(),
        format!("/ab/{}%00", "x".repeat(1025)),
    ] {
        let response = send_signed_request(
            "GET",
            &format!("{endpoint}{path}"),
            b"",
            std::iter::empty::<(&str, &str)>(),
        );
        assert_eq!(response.status, 400, "{path}: {response:?}");
        assert!(response.body.is_empty(), "{path}: {response:?}");
        assert!(
            response
                .headers
                .iter()
                .any(|(name, value)| name.eq_ignore_ascii_case("content-length") && value == "0"),
            "{path}: {response:?}"
        );
        assert!(
            response
                .headers
                .iter()
                .any(|(name, value)| name.eq_ignore_ascii_case("connection") && value == "close"),
            "{path}: {response:?}"
        );
    }

    let unknown_method = send_signed_request(
        "FOO",
        &format!("{endpoint}/abc/key"),
        b"",
        std::iter::empty::<(&str, &str)>(),
    );
    assert_eq!(unknown_method.status, 400, "{unknown_method:?}");
    assert!(unknown_method.body.contains("<Code>BadRequest</Code><Message>An error occurred when parsing the HTTP request.</Message>"), "{unknown_method:?}");
    assert!(
        unknown_method
            .headers
            .iter()
            .any(|(name, value)| name.eq_ignore_ascii_case("connection") && value == "close"),
        "{unknown_method:?}"
    );
}

/// PUT with invalid percent-encoded UTF-8 in the object key should fail.
/// e.g. `%80` is not valid UTF-8 (it's a continuation byte without a leader).
#[test]
fn test_put_invalid_percent_encoding_in_key() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        // %80 is an invalid UTF-8 byte — percent_decode_strict should reject it.
        let path = format!("/{}/bad%80key", bucket);
        let s = Signer::new("PUT", &path).body_hash(&sha256_hex(b"")).sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .send(b"".as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let body = resp.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(
            status, 400,
            "expected 400 for invalid percent-encoding, got {status}"
        );
        assert_error_code(&body, "InvalidURI");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_percent_encoded_nul_in_key_rejected() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let path = format!("/{bucket}/bad%00key");
        let (status, body) = raw_signed_request("PUT", &path, b"");
        assert_eq!(status, 400, "unexpected body: {body}");
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_percent_encoded_control_characters_in_key_accepted() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let cases = ["bad%01key", "bad%1Fkey", "bad%7Fkey", "bad%C2%80key"];

        for encoded_key in cases {
            let path = format!("/{bucket}/{encoded_key}");
            let (put_status, put_body) = raw_signed_request("PUT", &path, b"");
            assert_eq!(put_status, 200, "unexpected PUT body: {put_body}");

            let (head_status, head_body) = raw_signed_request("HEAD", &path, b"");
            assert_eq!(head_status, 200, "unexpected HEAD body: {head_body}");

            let (delete_status, delete_body) = raw_signed_request("DELETE", &path, b"");
            assert_eq!(delete_status, 204, "unexpected DELETE body: {delete_body}");
        }

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_put_duplicate_authorization() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let body = b"dup auth body";
        let path = format!("/{}/obj", bucket);
        let body_hash = sha256_hex(body);
        let s = Signer::new("PUT", &path).body_hash(&body_hash).sign();
        let url = format!("{}{}", CTX.endpoint(), path);
        // Send two Authorization headers
        let mut resp = agent()
            .put(&url)
            .header("Authorization", &s.authorization)
            .header("Authorization", &s.authorization)
            .header("x-amz-date", &s.amz_date)
            .header("x-amz-content-sha256", &s.amz_content_sha256)
            .send(body.as_ref())
            .expect("transport error");
        let status = resp.status().as_u16();
        let rbody = resp.body_mut().read_to_string().unwrap();
        assert_eq!(status, 501, "expected 501, got {}", status);
        assert_error_code(&rbody, "NotImplemented");
        assert!(
            rbody.contains("<Header>Authorization</Header>"),
            "expected Header element in response body, got {rbody}"
        );
        cleanup(&bucket, &[]).await;
    });
}

// ── System metadata raw round-trip shapes ───────────────────────────

#[test]
fn test_unrelated_non_utf8_header_does_not_preempt_authentication() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let key = "raw-obs-text";
        let path = format!("/{bucket}/{key}");
        let url = format!("{}{}", CTX.endpoint(), path);
        let original = b"signed-payload";
        let replacement = b"anonymous-payload";

        let send = |method: &str, body: &[u8], signed: bool| {
            let mut request = agent().request(method, &url).header_bytes("x-bad", b"\xff");
            if signed {
                let signature = Signer::new(method, &path)
                    .body_hash(&sha256_hex(body))
                    .sign();
                request = request
                    .header("Authorization", &signature.authorization)
                    .header("x-amz-date", &signature.amz_date)
                    .header("x-amz-content-sha256", &signature.amz_content_sha256);
            }
            request.send(body).expect("transport error")
        };

        let mut put = send("PUT", original, true);
        assert_eq!(
            put.status().as_u16(),
            200,
            "{:?}",
            put.body_mut().read_to_string()
        );
        let mut get = send("GET", b"", true);
        assert_eq!(get.status().as_u16(), 200);
        assert_eq!(get.body_mut().read_to_vec().unwrap(), original);

        for (method, body) in [("PUT", replacement.as_slice()), ("GET", b"".as_slice())] {
            let mut denied = send(method, body, false);
            assert_eq!(denied.status().as_u16(), 403, "{method}");
            let xml = denied.body_mut().read_to_string().unwrap();
            assert!(xml.contains("<Code>AccessDenied</Code>"), "{method}: {xml}");
        }
        let mut get = send("GET", b"", true);
        assert_eq!(get.status().as_u16(), 200);
        assert_eq!(get.body_mut().read_to_vec().unwrap(), original);
        cleanup(&bucket, &[key]).await;
    });
}

#[test]
fn test_signed_non_utf8_header_octets_are_authenticated() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        for (index, name) in ["x-bad", "x-amz-meta-raw", "content-type"]
            .iter()
            .enumerate()
        {
            let key = format!("signed-raw-{index}");
            let path = format!("/{bucket}/{key}");
            let url = format!("{}{}", CTX.endpoint(), path);
            let signature = sign_raw_header("PUT", &path, b"signed", name, b"\xff");
            let response = agent()
                .put(&url)
                .header("Authorization", &signature.authorization)
                .header("x-amz-date", &signature.amz_date)
                .header("x-amz-content-sha256", &signature.amz_content_sha256)
                .header_bytes(name, b"\xff")
                .send(b"signed")
                .expect("transport error");
            assert_eq!(response.status().as_u16(), 200, "{name}");
            for method in ["GET", "HEAD"] {
                let signed = Signer::new(method, &path).sign();
                let mut read = agent()
                    .request(method, &url)
                    .header("Authorization", &signed.authorization)
                    .header("x-amz-date", &signed.amz_date)
                    .header("x-amz-content-sha256", &signed.amz_content_sha256)
                    .call()
                    .expect("transport error");
                assert_eq!(read.status().as_u16(), 200, "{name} {method}");
                if *name == "content-type" {
                    assert_eq!(read.headers()["content-type"].as_bytes(), b"\xff");
                }
                if *name == "x-amz-meta-raw" {
                    assert_eq!(
                        read.headers()["x-amz-meta-raw"].as_bytes(),
                        b"=?UTF-8?B?w78=?=",
                        "{method}"
                    );
                }
                if method == "GET" {
                    assert_eq!(read.body_mut().read_to_vec().unwrap(), b"signed");
                }
            }
        }
        cleanup(&bucket, &["signed-raw-0", "signed-raw-1", "signed-raw-2"]).await;
    });
}

#[test]
fn test_raw_header_octet_sizes_and_acl_error() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        for (key, name, value) in [
            ("raw-user-size", "x-amz-meta-raw", vec![0xff; 512]),
            ("raw-section-size", "x-bad", vec![0xff; 4096]),
        ] {
            let path = format!("/{bucket}/{key}");
            let url = format!("{}{}", CTX.endpoint(), path);
            let signature = sign_raw_header("PUT", &path, b"original", name, &value);
            let response = agent()
                .put(&url)
                .header("Authorization", &signature.authorization)
                .header("x-amz-date", &signature.amz_date)
                .header("x-amz-content-sha256", &signature.amz_content_sha256)
                .header_bytes(name, &value)
                .send(b"original")
                .expect("transport error");
            assert_eq!(response.status().as_u16(), 200, "{name}");
            let (status, body) = raw_signed_request("GET", &path, b"");
            assert_eq!(status, 200, "{name}");
            assert_eq!(body, "original", "{name}");
        }

        let key = "raw-acl-error";
        let path = format!("/{bucket}/{key}");
        let url = format!("{}{}", CTX.endpoint(), path);
        assert_eq!(signed_put(&bucket, key, b"original").0, 200);
        let signature = sign_raw_header("PUT", &path, b"replacement", "x-amz-acl", b"\xff");
        let mut response = agent()
            .put(&url)
            .header("Authorization", &signature.authorization)
            .header("x-amz-date", &signature.amz_date)
            .header("x-amz-content-sha256", &signature.amz_content_sha256)
            .header_bytes("x-amz-acl", b"\xff")
            .send(b"replacement")
            .expect("transport error");
        assert_eq!(response.status().as_u16(), 400);
        let xml = response.body_mut().read_to_string().unwrap();
        assert!(xml.contains("<Code>InvalidArgument</Code>"), "{xml}");
        assert!(xml.contains("<ArgumentValue>ÿ</ArgumentValue>"), "{xml}");
        let (status, body) = raw_signed_request("GET", &path, b"");
        assert_eq!(status, 200);
        assert_eq!(body, "original");
        cleanup(&bucket, &["raw-user-size", "raw-section-size", key]).await;
    });
}

#[test]
fn test_system_metadata_headers_round_trip_raw_values_shape() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        // Raw values with commas and quotes must round-trip verbatim; SDK
        // clients would split some of these, so this must stay raw HTTP.
        let cases: &[(&str, &str)] = &[
            ("cache-control", "max-age=60,private"),
            ("content-disposition", "attachment;filename=\"report.pdf\""),
            ("content-encoding", "gzip,br"),
            ("content-language", "en-US,fr-CA"),
            ("content-type", "text/plain;charset=utf-8"),
            ("expires", "Mon, 15 Jan 2024 12:30:45 GMT"),
        ];

        for (index, (name, value)) in cases.iter().enumerate() {
            let key = format!("raw-header-roundtrip-{index}");
            let put = s3_tests::raw_object_with(
                "PUT",
                &bucket,
                &key,
                b"header-roundtrip-body",
                &[(name, value)],
            );
            assert_eq!(put.status, 200, "roundtrip PUT[{name}] failed: {put:?}");

            let mut expected = vec![
                ("etag", "{etag}"),
                ("content-length", "21"),
                ("last-modified", "{http_date}"),
                ("accept-ranges", "bytes"),
                ("x-amz-server-side-encryption", "AES256"),
                ("x-amz-request-id", "{request_id}"),
                ("x-amz-id-2", "{host_id}"),
                (name, value),
            ];
            if *name != "content-type" {
                expected.push(("content-type", "binary/octet-stream"));
            }
            let head = s3_tests::raw_object("HEAD", &bucket, &key);
            assert_shape(
                &format!("HeadObject raw system metadata [{name}]"),
                &head,
                &shape().status(200).headers(expected).body_empty(),
            );
        }

        for index in 0..6 {
            let key = format!("raw-header-roundtrip-{index}");
            let _ = CTX
                .client()
                .delete_object()
                .bucket(&bucket)
                .key(&key)
                .send()
                .await;
        }
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_copy_object_preserves_redirect_header_octets() {
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let source = "redirect-source";
        let redirect = "/caf\u{e9}";
        let expected = b"/caf\xc3\xa9";
        let send = |key: &str, source_key: Option<&str>, replace: bool| {
            let path = format!("/{bucket}/{key}");
            let url = format!("{}{}", CTX.endpoint(), path);
            let body: &[u8] = if source_key.is_some() { b"" } else { b"source" };
            let mut signer = Signer::new("PUT", &path)
                .body_hash(&sha256_hex(body))
                .header("x-amz-website-redirect-location", redirect);
            let copy_source = source_key.map(|source_key| format!("/{bucket}/{source_key}"));
            if let Some(copy_source) = &copy_source {
                signer = signer.header("x-amz-copy-source", copy_source);
            }
            if replace {
                signer = signer.header("x-amz-metadata-directive", "REPLACE");
            }
            let signed = signer.sign();
            let mut request = agent()
                .put(&url)
                .header("Authorization", &signed.authorization)
                .header("x-amz-date", &signed.amz_date)
                .header("x-amz-content-sha256", &signed.amz_content_sha256)
                .header("x-amz-website-redirect-location", redirect);
            if let Some(copy_source) = &copy_source {
                request = request.header("x-amz-copy-source", copy_source);
            }
            if replace {
                request = request.header("x-amz-metadata-directive", "REPLACE");
            }
            let mut response = request.send(body).expect("transport error");
            assert_eq!(
                response.status().as_u16(),
                200,
                "{:?}",
                response.body_mut().read_to_string()
            );
        };
        send(source, None, false);
        send("redirect-copy", Some(source), false);
        send("redirect-replace", Some(source), true);

        for key in [source, "redirect-copy", "redirect-replace"] {
            let path = format!("/{bucket}/{key}");
            let url = format!("{}{}", CTX.endpoint(), path);
            for method in ["GET", "HEAD"] {
                let signed = Signer::new(method, &path).sign();
                let mut response = agent()
                    .request(method, &url)
                    .header("Authorization", &signed.authorization)
                    .header("x-amz-date", &signed.amz_date)
                    .header("x-amz-content-sha256", &signed.amz_content_sha256)
                    .call()
                    .expect("transport error");
                assert_eq!(response.status().as_u16(), 200, "{key} {method}");
                assert_eq!(
                    response.headers()["x-amz-website-redirect-location"].as_bytes(),
                    expected,
                    "{key} {method}"
                );
                if method == "GET" {
                    assert_eq!(response.body_mut().read_to_vec().unwrap(), b"source");
                }
            }
        }
        cleanup(&bucket, &[source, "redirect-copy", "redirect-replace"]).await;
    });
}
