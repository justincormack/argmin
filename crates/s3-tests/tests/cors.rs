// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CorsConfiguration, CorsRule};
use s3_tests::{
    content_md5_header, create_account_regional_bucket_with_credentials, raw_alt_credentials,
    raw_bucket, send_signed_request,
    shape::{assert_shape, error_response_headers, id_headers, shape, ShapeSpec},
    sign_request_headers_with_credentials, unique_alt_account_regional_bucket, unique_bucket,
    RawResponse, SendRetryingOperationAborted, SignedRequestCredentials, CTX,
};
use std::collections::HashMap;
use std::time::Duration;

/// Build an agent that returns all HTTP responses (including 4xx/5xx) as Ok.
fn agent() -> s3_tests::Agent {
    s3_tests::test_agent()
}

struct PreflightSnapshot {
    status: u16,
    headers: HashMap<String, String>,
}

fn preflight_snapshot(
    url: &str,
    origin: Option<&str>,
    request_method: Option<&str>,
    request_headers: Option<&str>,
) -> PreflightSnapshot {
    let mut req = agent().options(url);
    if let Some(origin) = origin {
        req = req.header("Origin", origin);
    }
    if let Some(request_method) = request_method {
        req = req.header("Access-Control-Request-Method", request_method);
    }
    if let Some(request_headers) = request_headers {
        req = req.header("Access-Control-Request-Headers", request_headers);
    }

    let mut resp = req.call().expect("transport error");
    let status = resp.status().as_u16();
    let headers = resp
        .headers()
        .iter()
        .filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|value| (name.as_str().to_string(), value.to_string()))
        })
        .collect();
    let _ = resp.body_mut().read_to_string();

    PreflightSnapshot { status, headers }
}

fn raw_bucket_preflight(bucket: &str, origin: &str, request_method: &str) -> RawResponse {
    let url = format!("{}/{bucket}", CTX.endpoint());
    let mut response = agent()
        .options(&url)
        .header("Origin", origin)
        .header("Access-Control-Request-Method", request_method)
        .call()
        .expect("CORS preflight transport error");
    let headers = response
        .headers()
        .iter()
        .map(|(name, value)| {
            (
                name.as_str().to_string(),
                value
                    .to_str()
                    .expect("response header is valid UTF-8")
                    .to_string(),
            )
        })
        .collect();
    let (body, body_read_error) = match response.body_mut().read_to_string() {
        Ok(body) => (body, None),
        Err(error) => (String::new(), Some(error.to_string())),
    };
    RawResponse {
        status: response.status().as_u16(),
        headers,
        body,
        body_read_error,
    }
}

async fn wait_for_alt_bucket(bucket: &str) {
    const REQUIRED_CONSECUTIVE_SUCCESSES: usize = 3;
    const MAX_ATTEMPTS: usize = 40;

    let mut consecutive_successes = 0;
    let mut last_error = None;
    for attempt in 0..MAX_ATTEMPTS {
        match CTX.alt_client().head_bucket().bucket(bucket).send().await {
            Ok(_) => {
                consecutive_successes += 1;
                if consecutive_successes == REQUIRED_CONSECUTIVE_SUCCESSES {
                    return;
                }
            }
            Err(error) => {
                consecutive_successes = 0;
                last_error = Some(error);
            }
        }
        if attempt + 1 < MAX_ATTEMPTS {
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    panic!("alternate-account bucket did not converge: {last_error:?}");
}

fn assert_error_code(body: &str, code: &str) {
    let expected = format!("<Code>{code}</Code>");
    assert!(
        body.contains(&expected),
        "expected {expected} in body: {body}"
    );
}

fn cors_preflight_error_shape(message: &str) -> ShapeSpec {
    shape()
        .status(403)
        .headers(error_response_headers())
        .body(format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <Error><Code>AccessForbidden</Code><Message>{message}</Message>\
             <Method>GET</Method><ResourceType>BUCKET</ResourceType>\
             <RequestId>{{request_id}}</RequestId><HostId>{{host_id}}</HostId></Error>"
        ))
}

fn assert_cors_preflight_error(label: &str, response: &RawResponse, message: &str) {
    assert!(
        response.body.contains(&format!(
            "<Code>AccessForbidden</Code><Message>{message}</Message>"
        )),
        "{label}: unexpected CORS preflight response: {response:#?}"
    );
    assert_shape(label, response, &cors_preflight_error_shape(message));
}

async fn cors_preflight_error_eventually(
    bucket: &str,
    origin: &str,
    request_method: &str,
    message: &str,
    description: &str,
) {
    const REQUIRED_CONSECUTIVE_MATCHES: usize = 3;
    const MAX_ATTEMPTS: usize = 40;

    let expected_body_fragment =
        format!("<Code>AccessForbidden</Code><Message>{message}</Message>");
    let mut consecutive_matches = 0;
    let mut last_response = None;
    for attempt in 0..MAX_ATTEMPTS {
        let response = raw_bucket_preflight(bucket, origin, request_method);
        if response.status == 403 && response.body.contains(&expected_body_fragment) {
            consecutive_matches += 1;
            if consecutive_matches == REQUIRED_CONSECUTIVE_MATCHES {
                assert_cors_preflight_error(description, &response, message);
                return;
            }
        } else {
            consecutive_matches = 0;
        }
        last_response = Some(response);
        if attempt + 1 < MAX_ATTEMPTS {
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    panic!("{description} did not converge to the expected response: {last_response:#?}");
}

fn cors_config_xml_with_rules(rule_count: usize) -> String {
    let mut xml = String::from("<CORSConfiguration>");
    for i in 0..rule_count {
        xml.push_str("<CORSRule><AllowedOrigin>https://");
        xml.push_str(&i.to_string());
        xml.push_str(".example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule>");
    }
    xml.push_str("</CORSConfiguration>");
    xml
}

fn oversized_cors_config_xml() -> String {
    let mut xml = String::from("<CORSConfiguration><CORSRule><AllowedOrigin>https://");
    xml.push_str(&"a".repeat(65 * 1024));
    xml.push_str(".example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>");
    xml
}

fn put_bucket_cors_raw(bucket: &str, body: &[u8]) -> s3_tests::RawResponse {
    let url = format!("{}/{bucket}?cors", CTX.endpoint());
    let md5 = content_md5_header(body);
    send_signed_request("PUT", &url, body, [md5])
}

async fn preflight_status_eventually(
    url: &str,
    origin: Option<&str>,
    request_method: Option<&str>,
    request_headers: Option<&str>,
    expected_status: u16,
    description: &str,
) -> PreflightSnapshot {
    const MAX_ATTEMPTS: usize = 40;

    for attempt in 0..MAX_ATTEMPTS {
        let snapshot = preflight_snapshot(url, origin, request_method, request_headers);
        if snapshot.status == expected_status {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let confirmed = preflight_snapshot(url, origin, request_method, request_headers);
            if confirmed.status == expected_status {
                return confirmed;
            }
        }
        if attempt + 1 < MAX_ATTEMPTS {
            tokio::time::sleep(Duration::from_millis(250)).await;
            continue;
        }
        panic!(
            "{description} did not converge to HTTP {expected_status} for {url}, last status {}",
            snapshot.status
        );
    }

    unreachable!()
}

/// Create a bucket and set a CORS config on it.
async fn setup_cors_bucket(rules: Vec<CorsRule>) -> String {
    let client = CTX.client();
    let bucket = unique_bucket();
    s3_tests::create_bucket(client, &bucket).await.unwrap();

    let config = CorsConfiguration::builder()
        .set_cors_rules(Some(rules))
        .build()
        .unwrap();

    client
        .put_bucket_cors()
        .bucket(&bucket)
        .cors_configuration(config)
        .send()
        .await
        .unwrap();

    client
        .get_bucket_cors()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();

    bucket
}

/// Simple CORS rule builder for tests.
fn simple_rule(origin: &str, methods: &[&str]) -> CorsRule {
    CorsRule::builder()
        .allowed_origins(origin)
        .set_allowed_methods(Some(methods.iter().map(|m| m.to_string()).collect()))
        .build()
        .unwrap()
}

/// Cleanup helper.
async fn cleanup(bucket: &str, keys: &[&str]) {
    let client = CTX.client();
    for key in keys {
        let _ = s3_tests::delete_object_retrying_operation_aborted(client, bucket, key).await;
    }
    s3_tests::delete_bucket_retrying_operation_aborted(client, bucket).await;
}

#[test]
fn test_actual_cors_reflects_raw_origin_after_put_publication() {
    s3_tests::run(async {
        let bucket =
            setup_cors_bucket(vec![simple_rule("https://*.example.org", &["PUT", "GET"])]).await;
        let key = "raw-origin";
        let url = format!("{}/{bucket}/{key}", CTX.endpoint());
        let origin = b"https://\xff.example.org";
        CTX.client()
            .put_object()
            .bucket(&bucket)
            .key(key)
            .body(ByteStream::from_static(b"original"))
            .send()
            .await
            .unwrap();

        let signed = |method: &str, body: &[u8], with_origin: bool| {
            let credentials = SignedRequestCredentials {
                access_key: CTX.access_key(),
                secret_key: CTX.secret_key(),
                region: CTX.region(),
                tls_ca_pem: CTX.tls_ca_pem(),
            };
            let signature = sign_request_headers_with_credentials(
                method,
                &url,
                body,
                std::iter::empty::<(&str, &str)>(),
                credentials,
            );
            let mut request = agent().request(method, &url);
            for (name, value) in signature.headers() {
                request = request.header(name, value);
            }
            if with_origin {
                request = request.header_bytes("Origin", origin);
            }
            request.send(body).expect("transport error")
        };

        let mut put = signed("PUT", b"replacement", true);
        assert_eq!(
            put.status().as_u16(),
            200,
            "{:?}",
            put.body_mut().read_to_string()
        );
        assert_eq!(
            put.headers()["access-control-allow-origin"].as_bytes(),
            origin
        );

        let mut get = signed("GET", b"", true);
        assert_eq!(get.status().as_u16(), 200);
        assert_eq!(
            get.headers()["access-control-allow-origin"].as_bytes(),
            origin
        );
        assert_eq!(get.body_mut().read_to_vec().unwrap(), b"replacement");

        let mut plain_get = signed("GET", b"", false);
        assert_eq!(plain_get.status().as_u16(), 200);
        assert_eq!(plain_get.body_mut().read_to_vec().unwrap(), b"replacement");
        cleanup(&bucket, &[key]).await;
    });
}

#[test]
fn test_preflight_reflects_original_non_ascii_origin_octets() {
    s3_tests::run(async {
        let bucket = setup_cors_bucket(vec![simple_rule("https://*.example.org", &["GET"])]).await;
        let url = format!("{}/{bucket}", CTX.endpoint());
        preflight_status_eventually(
            &url,
            Some("https://ascii.example.org"),
            Some("GET"),
            None,
            200,
            "raw-origin preflight setup",
        )
        .await;
        for origin in [
            b"https://\xff.example.org".as_slice(),
            "https://ÿ.example.org".as_bytes(),
        ] {
            let mut response = agent()
                .options(&url)
                .header_bytes("Origin", origin)
                .header("Access-Control-Request-Method", "GET")
                .call()
                .expect("transport error");
            assert_eq!(
                response.status().as_u16(),
                200,
                "{:?}",
                response.body_mut().read_to_string()
            );
            assert_eq!(
                response.headers()["access-control-allow-origin"].as_bytes(),
                origin
            );
        }
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_preflight_rejects_invalid_requested_header_name() {
    s3_tests::run(async {
        let rule = CorsRule::builder()
            .allowed_origins("https://example.org")
            .allowed_methods("GET")
            .allowed_headers("*")
            .build()
            .unwrap();
        let bucket = setup_cors_bucket(vec![rule]).await;
        let url = format!("{}/{bucket}", CTX.endpoint());
        preflight_status_eventually(
            &url,
            Some("https://example.org"),
            Some("GET"),
            Some("x-valid"),
            200,
            "invalid-header preflight setup",
        )
        .await;
        for (value, offending) in [
            (b"x-\xff".as_slice(), "x-ÿ"),
            (b"x-a, x-\xff".as_slice(), " x-ÿ"),
            (b"x:a".as_slice(), "x:a"),
            (b"x a".as_slice(), "x a"),
        ] {
            let mut response = agent()
                .options(&url)
                .header("Origin", "https://example.org")
                .header("Access-Control-Request-Method", "GET")
                .header_bytes("Access-Control-Request-Headers", value)
                .call()
                .expect("transport error");
            assert_eq!(response.status().as_u16(), 400, "{value:?}");
            let body = response.body_mut().read_to_string().unwrap();
            assert!(body.contains("<Code>BadRequest</Code>"), "{body}");
            assert!(
                body.contains(&format!(
                    "Access-Control-Request-Headers \"{offending}\" contains invalid character."
                )),
                "{body}"
            );
            assert!(body.contains("<HostId>"), "{body}");
            assert!(!body.contains("<Resource>"), "{body}");
            assert!(!body.contains("&quot;"), "{body}");
        }
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_preflight_header_name_punctuation_and_echo_normalization() {
    s3_tests::run(async {
        let rule = CorsRule::builder()
            .allowed_origins("https://example.org")
            .allowed_methods("GET")
            .allowed_headers("*")
            .build()
            .unwrap();
        let bucket = setup_cors_bucket(vec![rule]).await;
        let url = format!("{}/{bucket}", CTX.endpoint());
        preflight_status_eventually(
            &url,
            Some("https://example.org"),
            Some("GET"),
            Some("x-ok"),
            200,
            "preflight header setup",
        )
        .await;
        for (value, echoed) in [
            ("x/a", "x/a"),
            ("x-(x)", "x-(x)"),
            ("x-@x", "x-@x"),
            ("x-a,Y-b", "x-a, y-b"),
            ("x-a,Y-b,,", "x-a, y-b"),
            ("x-a,,Y-b", "x-a, , y-b"),
            ("x-a, ,", "x-a,"),
        ] {
            let mut response = agent()
                .options(&url)
                .header("Origin", "https://example.org")
                .header("Access-Control-Request-Method", "GET")
                .header("Access-Control-Request-Headers", value)
                .call()
                .expect("transport error");
            assert_eq!(response.status().as_u16(), 200, "{value}");
            assert_eq!(
                response.headers()["access-control-allow-headers"].as_bytes(),
                echoed.as_bytes(),
                "{value}"
            );
            assert_eq!(response.body_mut().read_to_vec().unwrap(), b"");
        }
        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_preflight_empty_entries_require_explicit_header_permission() {
    s3_tests::run(async {
        let rule = CorsRule::builder()
            .allowed_origins("https://example.org")
            .allowed_methods("GET")
            .allowed_headers("x-a")
            .allowed_headers("x-b")
            .build()
            .unwrap();
        let bucket = setup_cors_bucket(vec![rule]).await;
        let url = format!("{}/{bucket}", CTX.endpoint());
        preflight_status_eventually(
            &url,
            Some("https://example.org"),
            Some("GET"),
            Some("x-a"),
            200,
            "explicit-header preflight setup",
        )
        .await;
        for (value, expected_status) in [
            ("x-a,x-b", 200),
            ("x-a,,", 200),
            (",x-a", 403),
            ("x-a,,x-b", 403),
            ("x-a, ,", 403),
        ] {
            let mut response = agent()
                .options(&url)
                .header("Origin", "https://example.org")
                .header("Access-Control-Request-Method", "GET")
                .header("Access-Control-Request-Headers", value)
                .call()
                .expect("transport error");
            assert_eq!(response.status().as_u16(), expected_status, "{value}");
            if expected_status == 403 {
                let body = response.body_mut().read_to_string().unwrap();
                assert!(
                    body.contains("<Code>AccessForbidden</Code>"),
                    "{value}: {body}"
                );
            } else {
                assert_eq!(response.body_mut().read_to_vec().unwrap(), b"");
            }
        }
        cleanup(&bucket, &[]).await;
    });
}

// ── PUT/GET/DELETE CORS configuration ───────────────────────────────────

#[test]
fn test_cors_set_get_delete() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = unique_bucket();
        s3_tests::create_bucket(client, &bucket).await.unwrap();

        // PUT CORS config
        let rule = CorsRule::builder()
            .allowed_origins("http://example.com")
            .allowed_methods("GET")
            .allowed_methods("PUT")
            .allowed_headers("*")
            .expose_headers("x-amz-request-id")
            .max_age_seconds(3600)
            .build()
            .unwrap();

        let config = CorsConfiguration::builder()
            .cors_rules(rule)
            .build()
            .unwrap();

        client
            .put_bucket_cors()
            .bucket(&bucket)
            .cors_configuration(config)
            .send()
            .await
            .unwrap();

        // GET CORS config
        let result = client
            .get_bucket_cors()
            .bucket(&bucket)
            .send()
            .await
            .unwrap();

        let rules = result.cors_rules();
        assert_eq!(rules.len(), 1);
        assert_eq!(rules[0].allowed_origins(), ["http://example.com"]);
        assert!(rules[0].allowed_methods().contains(&"GET".to_string()));
        assert!(rules[0].allowed_methods().contains(&"PUT".to_string()));

        // DELETE CORS config
        client
            .delete_bucket_cors()
            .bucket(&bucket)
            .send_retrying_operation_aborted("delete bucket CORS")
            .await
            .unwrap();

        // GET after delete should fail
        let result = client
            .get_bucket_cors()
            .bucket(&bucket)
            .send_retrying_operation_aborted("get bucket CORS after delete")
            .await;
        assert!(result.is_err());

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_cors_get_round_trip_multiple_rules_and_headers() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = unique_bucket();
        s3_tests::create_bucket(client, &bucket).await.unwrap();

        let rule1 = CorsRule::builder()
            .allowed_origins("http://example.com")
            .allowed_origins("https://example.org")
            .allowed_methods("GET")
            .allowed_methods("PUT")
            .allowed_headers("content-type")
            .allowed_headers("x-amz-meta-*")
            .expose_headers("etag")
            .expose_headers("x-amz-request-id")
            .max_age_seconds(3600)
            .build()
            .unwrap();
        let rule2 = CorsRule::builder()
            .allowed_origins("*")
            .allowed_methods("HEAD")
            .allowed_methods("POST")
            .allowed_headers("authorization")
            .expose_headers("x-amz-version-id")
            .max_age_seconds(60)
            .build()
            .unwrap();

        let config = CorsConfiguration::builder()
            .cors_rules(rule1)
            .cors_rules(rule2)
            .build()
            .unwrap();

        client
            .put_bucket_cors()
            .bucket(&bucket)
            .cors_configuration(config)
            .send()
            .await
            .unwrap();

        let resp = client
            .get_bucket_cors()
            .bucket(&bucket)
            .send()
            .await
            .unwrap();
        let rules = resp.cors_rules();
        assert_eq!(rules.len(), 2);

        assert_eq!(
            rules[0].allowed_origins(),
            ["http://example.com", "https://example.org"]
        );
        assert!(rules[0].allowed_methods().contains(&"GET".to_string()));
        assert!(rules[0].allowed_methods().contains(&"PUT".to_string()));
        assert!(rules[0]
            .allowed_headers()
            .contains(&"content-type".to_string()));
        assert!(rules[0]
            .allowed_headers()
            .contains(&"x-amz-meta-*".to_string()));
        assert!(rules[0].expose_headers().contains(&"etag".to_string()));
        assert!(rules[0]
            .expose_headers()
            .contains(&"x-amz-request-id".to_string()));
        assert_eq!(rules[0].max_age_seconds(), Some(3600));

        assert_eq!(rules[1].allowed_origins(), ["*"]);
        assert!(rules[1].allowed_methods().contains(&"HEAD".to_string()));
        assert!(rules[1].allowed_methods().contains(&"POST".to_string()));
        assert!(rules[1]
            .allowed_headers()
            .contains(&"authorization".to_string()));
        assert!(rules[1]
            .expose_headers()
            .contains(&"x-amz-version-id".to_string()));
        assert_eq!(rules[1].max_age_seconds(), Some(60));

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_cors_raw_get_returns_canonical_xml() {
    s3_tests::run(async {
        let bucket = unique_bucket();
        s3_tests::create_bucket(CTX.client(), &bucket)
            .await
            .unwrap();

        let body = br#"
            <CORSConfiguration>
                <CORSRule>
                    <ExposeHeader>x-amz-request-id</ExposeHeader>
                    <AllowedMethod>PUT</AllowedMethod>
                    <AllowedOrigin>https://example.org</AllowedOrigin>
                    <AllowedHeader>x-amz-meta-*</AllowedHeader>
                    <AllowedMethod>GET</AllowedMethod>
                    <ExposeHeader>etag</ExposeHeader>
                    <AllowedHeader>content-type</AllowedHeader>
                    <MaxAgeSeconds>3600</MaxAgeSeconds>
                </CORSRule>
                <CORSRule>
                    <AllowedMethod>HEAD</AllowedMethod>
                    <AllowedOrigin>*</AllowedOrigin>
                </CORSRule>
            </CORSConfiguration>
        "#;

        let parsed = server_http::http::xml::parse_cors_config_xml(body).unwrap();
        let expected = server_http::http::xml::get_cors_config_xml(&parsed);

        let put = put_bucket_cors_raw(&bucket, body);
        assert_eq!(put.status, 200, "unexpected body: {}", put.body);

        let url = format!("{}/{}?cors", CTX.endpoint(), bucket);
        let get = send_signed_request("GET", &url, b"", std::iter::empty::<(String, String)>());

        cleanup(&bucket, &[]).await;

        assert_eq!(get.status, 200, "unexpected body: {}", get.body);
        assert_eq!(get.body, expected);
    });
}

#[test]
fn test_cors_put_max_rules() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = unique_bucket();
        s3_tests::create_bucket(client, &bucket).await.unwrap();

        let body = cors_config_xml_with_rules(100);
        let response = put_bucket_cors_raw(&bucket, body.as_bytes());
        assert_eq!(response.status, 200, "unexpected body: {}", response.body);

        let result = client
            .get_bucket_cors()
            .bucket(&bucket)
            .send()
            .await
            .unwrap();
        assert_eq!(result.cors_rules().len(), 100);

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_cors_put_too_many_rules_rejected() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = unique_bucket();
        s3_tests::create_bucket(client, &bucket).await.unwrap();

        let body = cors_config_xml_with_rules(101);
        let response = put_bucket_cors_raw(&bucket, body.as_bytes());
        assert_eq!(response.status, 400, "unexpected body: {}", response.body);
        assert_error_code(&response.body, "InvalidRequest");

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_cors_put_oversized_config_rejected() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = unique_bucket();
        s3_tests::create_bucket(client, &bucket).await.unwrap();

        let body = oversized_cors_config_xml();
        assert!(
            body.len() > 64 * 1024,
            "test body must exceed 64 KiB, got {}",
            body.len()
        );
        let response = put_bucket_cors_raw(&bucket, body.as_bytes());
        assert_eq!(response.status, 400, "unexpected body: {}", response.body);
        assert_error_code(&response.body, "MaxMessageLengthExceeded");
        assert!(
            response
                .body
                .contains("<MaxMessageLengthBytes>65536</MaxMessageLengthBytes>"),
            "unexpected body: {}",
            response.body
        );

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_cors_get_no_config() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = unique_bucket();
        s3_tests::create_bucket(client, &bucket).await.unwrap();

        // GET CORS with no config should return error
        let result = client
            .get_bucket_cors()
            .bucket(&bucket)
            .send_retrying_operation_aborted("get missing bucket CORS")
            .await;
        assert!(result.is_err());

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_cors_delete_no_config() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = unique_bucket();
        s3_tests::create_bucket(client, &bucket).await.unwrap();

        // DELETE CORS when no config → should succeed (idempotent, 204)
        client
            .delete_bucket_cors()
            .bucket(&bucket)
            .send()
            .await
            .unwrap();

        cleanup(&bucket, &[]).await;
    });
}

// ── Preflight (OPTIONS) tests ───────────────────────────────────────────

#[test]
fn test_cross_account_regional_bucket_cors_preflight_reveals_existence() {
    s3_tests::run(async {
        let existing_bucket = unique_alt_account_regional_bucket();
        let missing_bucket = unique_alt_account_regional_bucket();
        let created = create_account_regional_bucket_with_credentials(
            &existing_bucket,
            raw_alt_credentials(),
        );
        assert_eq!(
            created.status, 200,
            "failed to create alternate-account bucket: {created:#?}"
        );
        wait_for_alt_bucket(&existing_bucket).await;

        let existing = raw_bucket_preflight(&existing_bucket, "https://example.com", "GET");
        let missing = raw_bucket_preflight(&missing_bucket, "https://example.com", "GET");
        s3_tests::delete_bucket_retrying_operation_aborted(CTX.alt_client(), &existing_bucket)
            .await;

        assert_cors_preflight_error(
            "CORS preflight for existing foreign account-regional bucket",
            &existing,
            "CORSResponse: CORS is not enabled for this bucket.",
        );
        assert_cors_preflight_error(
            "CORS preflight for missing foreign account-regional bucket",
            &missing,
            "CORSResponse: Bucket not found",
        );
    });
}

#[test]
fn test_cors_preflight_basic() {
    s3_tests::run(async {
        let rule = simple_rule("http://example.com", &["GET", "PUT"]);
        let bucket = setup_cors_bucket(vec![rule]).await;

        let url = format!("{}/{}", CTX.endpoint(), bucket);
        let resp = preflight_status_eventually(
            &url,
            Some("http://example.com"),
            Some("GET"),
            None,
            200,
            "basic CORS preflight",
        )
        .await;
        assert_eq!(
            resp.headers
                .get("access-control-allow-origin")
                .map(String::as_str),
            Some("http://example.com")
        );
        assert!(resp.headers.contains_key("access-control-allow-methods"));

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_cors_preflight_ignores_non_empty_body() {
    s3_tests::run(async {
        let rule = simple_rule("http://example.com", &["GET"]);
        let bucket = setup_cors_bucket(vec![rule]).await;
        let url = format!("{}/{}", CTX.endpoint(), bucket);

        let mut resp = agent()
            .options(&url)
            .header("Origin", "http://example.com")
            .header("Access-Control-Request-Method", "GET")
            .send("this body should not affect preflight evaluation")
            .expect("transport error");
        let body = resp.body_mut().read_to_string().unwrap();

        assert_eq!(resp.status().as_u16(), 200, "unexpected body: {body}");
        assert_eq!(
            resp.headers()
                .get("Access-Control-Allow-Origin")
                .map(|h| h.to_str().unwrap()),
            Some("http://example.com")
        );

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_cors_preflight_no_match() {
    s3_tests::run(async {
        let rule = simple_rule("http://example.com", &["GET"]);
        let bucket = setup_cors_bucket(vec![rule]).await;

        cors_preflight_error_eventually(
            &bucket,
            "http://other.com",
            "GET",
            "CORSResponse: This CORS request is not allowed. This is usually because the evalution of Origin, request method / Access-Control-Request-Method or Access-Control-Request-Headers are not whitelisted by the resource's CORS spec.",
            "non-matching CORS preflight",
        )
        .await;

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_cors_preflight_missing_request_method() {
    s3_tests::run(async {
        let rule = CorsRule::builder()
            .allowed_origins("http://example.com")
            .allowed_methods("GET")
            .build()
            .unwrap();
        let bucket = setup_cors_bucket(vec![rule]).await;

        // OPTIONS with Origin but without Access-Control-Request-Method → 403
        let url = format!("{}/{}", CTX.endpoint(), bucket);
        let mut resp = agent()
            .options(&url)
            .header("Origin", "http://example.com")
            .call()
            .expect("transport error");
        let _ = resp.body_mut().read_to_string();

        assert_eq!(resp.status().as_u16(), 403);

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_cors_preflight_missing_origin() {
    s3_tests::run(async {
        let rule = CorsRule::builder()
            .allowed_origins("http://example.com")
            .allowed_methods("GET")
            .build()
            .unwrap();
        let bucket = setup_cors_bucket(vec![rule]).await;

        // OPTIONS without Origin header → 400
        let url = format!("{}/{}", CTX.endpoint(), bucket);
        let mut resp = agent()
            .options(&url)
            .header("Access-Control-Request-Method", "GET")
            .call()
            .expect("transport error");
        let _ = resp.body_mut().read_to_string();

        assert_eq!(resp.status().as_u16(), 400);

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_cors_preflight_with_headers() {
    s3_tests::run(async {
        let rule = CorsRule::builder()
            .allowed_origins("http://example.com")
            .allowed_methods("GET")
            .allowed_headers("x-custom-header")
            .allowed_headers("content-type")
            .build()
            .unwrap();
        let bucket = setup_cors_bucket(vec![rule]).await;

        let url = format!("{}/{}", CTX.endpoint(), bucket);
        let resp = preflight_status_eventually(
            &url,
            Some("http://example.com"),
            Some("GET"),
            Some("x-custom-header, content-type"),
            200,
            "CORS preflight with headers",
        )
        .await;

        assert_eq!(resp.status, 200);
        assert!(resp.headers.contains_key("access-control-allow-headers"));

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_cors_preflight_wildcard_origin() {
    s3_tests::run(async {
        let rule = simple_rule("*", &["GET"]);
        let bucket = setup_cors_bucket(vec![rule]).await;

        let url = format!("{}/{}", CTX.endpoint(), bucket);
        let resp = preflight_status_eventually(
            &url,
            Some("http://anything.com"),
            Some("GET"),
            None,
            200,
            "wildcard-origin CORS preflight",
        )
        .await;

        assert_eq!(resp.status, 200);
        assert_eq!(
            resp.headers
                .get("access-control-allow-origin")
                .map(String::as_str),
            Some("*")
        );
        // Wildcard origin should NOT set Allow-Credentials
        assert!(!resp
            .headers
            .contains_key("access-control-allow-credentials"));

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_cors_preflight_wildcard_headers() {
    s3_tests::run(async {
        let rule = CorsRule::builder()
            .allowed_origins("http://example.com")
            .allowed_methods("GET")
            .allowed_headers("*")
            .build()
            .unwrap();
        let bucket = setup_cors_bucket(vec![rule]).await;

        let url = format!("{}/{}", CTX.endpoint(), bucket);
        let resp = preflight_status_eventually(
            &url,
            Some("http://example.com"),
            Some("GET"),
            Some("x-anything, x-whatever"),
            200,
            "wildcard-header CORS preflight",
        )
        .await;

        assert_eq!(resp.status, 200);

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_cors_preflight_rejects_disallowed_request_headers() {
    s3_tests::run(async {
        let rule = CorsRule::builder()
            .allowed_origins("http://example.com")
            .allowed_methods("GET")
            .allowed_headers("x-amz-meta-header1")
            .build()
            .unwrap();
        let bucket = setup_cors_bucket(vec![rule]).await;

        let url = format!("{}/{}/missing", CTX.endpoint(), bucket);
        let resp = preflight_status_eventually(
            &url,
            Some("http://example.com"),
            Some("GET"),
            Some("x-amz-meta-header2"),
            403,
            "disallowed-header CORS preflight",
        )
        .await;

        assert_eq!(resp.status, 403);
        assert!(!resp.headers.contains_key("access-control-allow-origin"));
        assert!(!resp.headers.contains_key("access-control-allow-methods"));

        cleanup(&bucket, &[]).await;
    });
}

// ── Actual request CORS headers ─────────────────────────────────────────

#[test]
fn test_cors_actual_request_headers() {
    s3_tests::run(async {
        let client = CTX.client();
        let rule = CorsRule::builder()
            .allowed_origins("http://example.com")
            .allowed_methods("GET")
            .expose_headers("x-amz-request-id")
            .build()
            .unwrap();
        let bucket = setup_cors_bucket(vec![rule]).await;

        client
            .put_object()
            .bucket(&bucket)
            .key("obj")
            .body(ByteStream::from_static(b"hello"))
            .send()
            .await
            .unwrap();

        // Anonymous GET on private bucket returns 403, but CORS headers
        // should still be appended when origin matches.
        let url = format!("{}/{}/obj", CTX.endpoint(), bucket);
        let mut resp = agent()
            .get(&url)
            .header("Origin", "http://example.com")
            .call()
            .expect("transport error");
        let _ = resp.body_mut().read_to_string();

        assert_eq!(
            resp.headers()
                .get("Access-Control-Allow-Origin")
                .map(|h| h.to_str().unwrap()),
            Some("http://example.com"),
            "CORS headers should be present even on 403 responses"
        );

        cleanup(&bucket, &["obj"]).await;
    });
}

#[test]
fn test_cors_actual_signed_put() {
    s3_tests::run(async {
        let bucket = setup_cors_bucket(vec![simple_rule("https://example.com", &["PUT"])]).await;
        let url = format!("{}/{bucket}/obj", CTX.endpoint());
        let response =
            send_signed_request("PUT", &url, b"hello", [("Origin", "https://example.com")]);
        assert_eq!(response.status, 200, "{}", response.body);
        assert_eq!(
            response
                .headers
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case("access-control-allow-origin"))
                .map(|(_, value)| value.as_str()),
            Some("https://example.com")
        );
        cleanup(&bucket, &["obj"]).await;
    });
}

#[test]
fn test_cors_actual_tagging_operations() {
    s3_tests::run(async {
        let bucket = setup_cors_bucket(vec![simple_rule(
            "https://example.com",
            &["GET", "PUT", "DELETE"],
        )])
        .await;
        CTX.client()
            .put_object()
            .bucket(&bucket)
            .key("tagged")
            .body(ByteStream::from_static(b"payload"))
            .send()
            .await
            .unwrap();
        let tags = b"<Tagging><TagSet><Tag><Key>a</Key><Value>b</Value></Tag></TagSet></Tagging>";
        for (method, path, body, status) in [
            ("GET", format!("/{bucket}?tagging"), b"".as_slice(), 404),
            ("PUT", format!("/{bucket}?tagging"), tags.as_slice(), 204),
            ("GET", format!("/{bucket}?tagging"), b"".as_slice(), 200),
            ("DELETE", format!("/{bucket}?tagging"), b"".as_slice(), 204),
            (
                "GET",
                format!("/{bucket}/tagged?tagging"),
                b"".as_slice(),
                200,
            ),
            (
                "PUT",
                format!("/{bucket}/tagged?tagging"),
                tags.as_slice(),
                200,
            ),
            (
                "DELETE",
                format!("/{bucket}/tagged?tagging"),
                b"".as_slice(),
                204,
            ),
        ] {
            let mut headers = vec![("Origin".to_string(), "https://example.com".to_string())];
            if method == "PUT" {
                headers.push(content_md5_header(body));
            }
            let response =
                send_signed_request(method, &format!("{}{path}", CTX.endpoint()), body, headers);
            assert_eq!(
                response.status, status,
                "{method} {path}: {}",
                response.body
            );
            assert_eq!(
                s3_tests::raw_response_header(&response, "access-control-allow-origin"),
                Some("https://example.com"),
                "{method} {path}: {response:?}"
            );
        }
        cleanup(&bucket, &["tagged"]).await;
    });
}

#[test]
fn test_cors_actual_upload_part() {
    s3_tests::run(async {
        let bucket = setup_cors_bucket(vec![simple_rule("https://example.com", &["PUT"])]).await;
        let client = CTX.client();
        let upload = client
            .create_multipart_upload()
            .bucket(&bucket)
            .key("part-object")
            .send()
            .await
            .unwrap();
        let upload_id = upload.upload_id().expect("multipart upload ID");
        let url = format!(
            "{}/{bucket}/part-object?partNumber=1&uploadId={upload_id}",
            CTX.endpoint()
        );
        let response = send_signed_request(
            "PUT",
            &url,
            b"part payload",
            [("Origin", "https://example.com")],
        );
        assert_eq!(response.status, 200, "{}", response.body);
        assert_eq!(
            response
                .headers
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case("access-control-allow-origin"))
                .map(|(_, value)| value.as_str()),
            Some("https://example.com")
        );
        client
            .abort_multipart_upload()
            .bucket(&bucket)
            .key("part-object")
            .upload_id(upload_id)
            .send()
            .await
            .unwrap();
        let missing = send_signed_request(
            "PUT",
            &url,
            b"part payload",
            [("Origin", "https://example.com")],
        );
        assert_eq!(missing.status, 404, "{}", missing.body);
        assert!(
            missing.body.contains("<Code>NoSuchUpload</Code>"),
            "{}",
            missing.body
        );
        assert_eq!(
            missing
                .headers
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case("access-control-allow-origin"))
                .map(|(_, value)| value.as_str()),
            Some("https://example.com")
        );
        let check_missing_id = |bucket_exists: bool| {
            for query in ["partNumber=1", "partNumber=1&uploadId="] {
                let url = format!("{}/{bucket}/part-object?{query}", CTX.endpoint());
                for origin in [None, Some("https://example.com")] {
                    let response = send_signed_request(
                        "PUT",
                        &url,
                        b"part payload",
                        origin.into_iter().map(|value| ("Origin", value)),
                    );
                    assert_eq!(
                        response.status, 400,
                        "bucket_exists={bucket_exists} query={query} origin={origin:?}: {}",
                        response.body
                    );
                    assert!(
                        response.body.contains("<Code>InvalidArgument</Code>"),
                        "bucket_exists={bucket_exists} query={query} origin={origin:?}: {}",
                        response.body
                    );
                    assert_eq!(
                        response
                            .headers
                            .iter()
                            .find(|(name, _)| name
                                .eq_ignore_ascii_case("access-control-allow-origin"))
                            .map(|(_, value)| value.as_str()),
                        if bucket_exists { origin } else { None },
                        "bucket_exists={bucket_exists} query={query} origin={origin:?}"
                    );
                }
            }
        };
        check_missing_id(true);
        cleanup(&bucket, &[]).await;
        check_missing_id(false);
        let absent_bucket = send_signed_request(
            "PUT",
            &url,
            b"part payload",
            [("Origin", "https://example.com")],
        );
        assert_eq!(absent_bucket.status, 404, "{}", absent_bucket.body);
        assert!(
            absent_bucket.body.contains("<Code>NoSuchBucket</Code>"),
            "{}",
            absent_bucket.body
        );
        assert!(
            absent_bucket
                .headers
                .iter()
                .all(|(name, _)| !name.eq_ignore_ascii_case("access-control-allow-origin")),
            "missing bucket supplied CORS: {:?}",
            absent_bucket.headers
        );
        for length in [14, 128, 1025] {
            let upload_id = "a".repeat(length);
            let url = format!(
                "{}/{bucket}/part-object?partNumber=1&uploadId={upload_id}",
                CTX.endpoint()
            );
            for origin in [None, Some("https://example.com")] {
                let response = send_signed_request(
                    "PUT",
                    &url,
                    b"part payload",
                    origin.into_iter().map(|value| ("Origin", value)),
                );
                assert_eq!(
                    response.status, 404,
                    "length={length} origin={origin:?}: {}",
                    response.body
                );
                assert!(
                    response.body.contains("<Code>NoSuchBucket</Code>"),
                    "length={length} origin={origin:?}: {}",
                    response.body
                );
                assert!(
                    response
                        .headers
                        .iter()
                        .all(|(name, _)| !name.eq_ignore_ascii_case("access-control-allow-origin")),
                    "length={length} origin={origin:?}: {:?}",
                    response.headers
                );
            }
        }
    });
}

#[test]
fn test_cors_actual_streaming_transport_rejection() {
    s3_tests::run(async {
        let bucket = setup_cors_bucket(vec![simple_rule("https://example.com", &["PUT"])]).await;
        let url = format!("{}/{bucket}/obj", CTX.endpoint());
        let mut response = agent()
            .put(&url)
            .header("Origin", "https://example.com")
            .header("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
            .header("Content-Encoding", "aws-chunked")
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .header("Content-Length", "0")
            .send(&b""[..])
            .expect("transport error");
        let status = response.status().as_u16();
        let allow_origin = response
            .headers()
            .get("Access-Control-Allow-Origin")
            .map(|value| value.to_str().unwrap().to_owned());
        let body = response.body_mut().read_to_string().unwrap_or_default();
        assert_eq!(status, 411, "{body}");
        assert_eq!(allow_origin.as_deref(), Some("https://example.com"));
        cleanup(&bucket, &[]).await;
    });
}

// ── Multiple rules ──────────────────────────────────────────────────────

#[test]
fn test_cors_multiple_rules() {
    s3_tests::run(async {
        let rule1 = CorsRule::builder()
            .allowed_origins("http://first.com")
            .allowed_methods("GET")
            .max_age_seconds(100)
            .build()
            .unwrap();
        let rule2 = CorsRule::builder()
            .allowed_origins("*")
            .allowed_methods("GET")
            .allowed_methods("POST")
            .max_age_seconds(200)
            .build()
            .unwrap();
        let bucket = setup_cors_bucket(vec![rule1, rule2]).await;

        // http://first.com should match rule1 (first match wins)
        let url = format!("{}/{}", CTX.endpoint(), bucket);
        let mut resp = agent()
            .options(&url)
            .header("Origin", "http://first.com")
            .header("Access-Control-Request-Method", "GET")
            .call()
            .expect("transport error");
        let _ = resp.body_mut().read_to_string();

        assert_eq!(resp.status().as_u16(), 200);
        // Should get max-age from rule1 (100), not rule2 (200)
        assert_eq!(
            resp.headers()
                .get("Access-Control-Max-Age")
                .map(|h| h.to_str().unwrap()),
            Some("100")
        );

        // http://other.com should match rule2 (wildcard)
        let mut resp = agent()
            .options(&url)
            .header("Origin", "http://other.com")
            .header("Access-Control-Request-Method", "GET")
            .call()
            .expect("transport error");
        let _ = resp.body_mut().read_to_string();

        assert_eq!(resp.status().as_u16(), 200);
        assert_eq!(
            resp.headers()
                .get("Access-Control-Max-Age")
                .map(|h| h.to_str().unwrap()),
            Some("200")
        );

        cleanup(&bucket, &[]).await;
    });
}

// ── Wildcard origin pattern ─────────────────────────────────────────────

#[test]
fn test_cors_origin_with_wildcard() {
    s3_tests::run(async {
        let rule = CorsRule::builder()
            .allowed_origins("http://*.example.com")
            .allowed_methods("GET")
            .build()
            .unwrap();
        let bucket = setup_cors_bucket(vec![rule]).await;

        let url = format!("{}/{}", CTX.endpoint(), bucket);

        // Subdomain should match
        let mut resp = agent()
            .options(&url)
            .header("Origin", "http://sub.example.com")
            .header("Access-Control-Request-Method", "GET")
            .call()
            .expect("transport error");
        let _ = resp.body_mut().read_to_string();
        assert_eq!(resp.status().as_u16(), 200);

        // Bare domain should not match
        let mut resp = agent()
            .options(&url)
            .header("Origin", "http://example.com")
            .header("Access-Control-Request-Method", "GET")
            .call()
            .expect("transport error");
        let _ = resp.body_mut().read_to_string();
        assert_eq!(resp.status().as_u16(), 403);

        cleanup(&bucket, &[]).await;
    });
}

#[test]
fn test_cors_preflight_origin_wildcard_matrix() {
    s3_tests::run(async {
        let bucket = setup_cors_bucket(vec![
            simple_rule("http://*suffix", &["GET"]),
            simple_rule("http://start*end", &["GET"]),
            simple_rule("http://prefix*", &["GET"]),
            simple_rule("http://*.put", &["PUT"]),
        ])
        .await;

        let url = format!("{}/{}", CTX.endpoint(), bucket);
        let cases = [
            (
                "http://foo.suffix",
                "GET",
                200,
                Some("http://foo.suffix"),
                Some("GET"),
            ),
            ("http://foo.suffix.get", "GET", 403, None, None),
            (
                "http://startend",
                "GET",
                200,
                Some("http://startend"),
                Some("GET"),
            ),
            (
                "http://start12end",
                "GET",
                200,
                Some("http://start12end"),
                Some("GET"),
            ),
            ("http://0start12end", "GET", 403, None, None),
            (
                "http://prefix",
                "GET",
                200,
                Some("http://prefix"),
                Some("GET"),
            ),
            (
                "http://prefix.suffix",
                "GET",
                200,
                Some("http://prefix.suffix"),
                Some("GET"),
            ),
            ("http://bla.prefix", "GET", 403, None, None),
            ("http://foo.put", "GET", 403, None, None),
            (
                "http://foo.put",
                "PUT",
                200,
                Some("http://foo.put"),
                Some("PUT"),
            ),
        ];

        for (origin, method, status, allow_origin, allow_methods) in cases {
            let mut resp = agent()
                .options(&url)
                .header("Origin", origin)
                .header("Access-Control-Request-Method", method)
                .call()
                .expect("transport error");
            let _ = resp.body_mut().read_to_string();

            assert_eq!(
                resp.status().as_u16(),
                status,
                "origin={origin} method={method}"
            );
            assert_eq!(
                resp.headers()
                    .get("Access-Control-Allow-Origin")
                    .map(|h| h.to_str().unwrap()),
                allow_origin,
                "origin={origin} method={method}"
            );
            assert_eq!(
                resp.headers()
                    .get("Access-Control-Allow-Methods")
                    .map(|h| h.to_str().unwrap()),
                allow_methods,
                "origin={origin} method={method}"
            );
        }

        cleanup(&bucket, &[]).await;
    });
}

// ── MaxAgeSeconds ───────────────────────────────────────────────────────

#[test]
fn test_cors_max_age() {
    s3_tests::run(async {
        let rule = CorsRule::builder()
            .allowed_origins("http://example.com")
            .allowed_methods("GET")
            .max_age_seconds(7200)
            .build()
            .unwrap();
        let bucket = setup_cors_bucket(vec![rule]).await;

        let url = format!("{}/{}", CTX.endpoint(), bucket);
        let mut resp = agent()
            .options(&url)
            .header("Origin", "http://example.com")
            .header("Access-Control-Request-Method", "GET")
            .call()
            .expect("transport error");
        let _ = resp.body_mut().read_to_string();

        assert_eq!(resp.status().as_u16(), 200);
        assert_eq!(
            resp.headers()
                .get("Access-Control-Max-Age")
                .map(|h| h.to_str().unwrap()),
            Some("7200")
        );

        cleanup(&bucket, &[]).await;
    });
}

// ── GetBucketCors response shape ────────────────────────────────────

#[test]
fn test_get_bucket_cors_response_shape() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = unique_bucket();
        s3_tests::create_bucket(client, &bucket).await.unwrap();

        let cors = aws_sdk_s3::types::CorsConfiguration::builder()
            .cors_rules(
                aws_sdk_s3::types::CorsRule::builder()
                    .allowed_origins("https://example.com")
                    .allowed_methods("GET")
                    .allowed_methods("PUT")
                    .allowed_headers("*")
                    .expose_headers("x-amz-request-id")
                    .max_age_seconds(3600)
                    .build()
                    .unwrap(),
            )
            .build()
            .unwrap();
        client
            .put_bucket_cors()
            .bucket(&bucket)
            .cors_configuration(cors)
            .send()
            .await
            .expect("put bucket cors");

        let response = raw_bucket("GET", &bucket, Some("cors="));
        assert_shape(
            "GetBucketCors",
            &response,
            &shape().status(200).headers(id_headers()).body(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CORSConfiguration \
                     xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><CORSRule>\
                     <AllowedOrigin>https://example.com</AllowedOrigin>\
                     <AllowedMethod>GET</AllowedMethod><AllowedMethod>PUT</AllowedMethod>\
                     <MaxAgeSeconds>3600</MaxAgeSeconds>\
                     <ExposeHeader>x-amz-request-id</ExposeHeader>\
                     <AllowedHeader>*</AllowedHeader></CORSRule></CORSConfiguration>",
            ),
        );

        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}

/// Full ack shapes for PutBucketCors (200) and DeleteBucketCors (204).
#[test]
fn test_cors_write_ack_shapes() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = unique_bucket();
        s3_tests::create_bucket(client, &bucket).await.unwrap();

        let config = "<CORSConfiguration><CORSRule>\
             <AllowedOrigin>https://example.com</AllowedOrigin>\
             <AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>";
        let md5 = content_md5_header(config.as_bytes());
        let put = send_signed_request(
            "PUT",
            &format!("{}/{}?cors=", CTX.endpoint(), bucket),
            config.as_bytes(),
            [(md5.0.as_str(), md5.1.as_str())],
        );
        assert_shape(
            "PutBucketCors ack",
            &put,
            &shape().status(200).headers(id_headers()).body_empty(),
        );
        assert_shape(
            "DeleteBucketCors ack",
            &raw_bucket("DELETE", &bucket, Some("cors=")),
            &shape().status(204).headers(id_headers()).body_empty(),
        );

        s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    });
}
