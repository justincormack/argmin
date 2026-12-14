// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use aws_smithy_types::{body::SdkBody, byte_stream::ByteStream};
use hyper::HeaderMap;
use s3_history::{Outcome, Request};
use s3_tests::helpers::top_level_error_field;
use s3_tests::{
    sign_request_headers_with_credentials, single_attempt_http_client, RawHyperClient,
    SignedRequestCredentials,
};
use tokio::time::{timeout_at, Instant};

pub struct Frontend<'a> {
    pub endpoint: &'a str,
    credentials: SignedRequestCredentials<'a>,
    client: RawHyperClient,
}

pub struct Observation {
    pub outcome: Outcome,
    pub status: Option<u16>,
    pub request_id: Option<String>,
    pub host_id: Option<String>,
    pub issue: Option<&'static str>,
}

impl<'a> Frontend<'a> {
    pub fn new(endpoint: &'a str, credentials: SignedRequestCredentials<'a>) -> Self {
        Self {
            endpoint,
            credentials,
            client: single_attempt_http_client(endpoint, credentials.tls_ca_pem),
        }
    }

    // Signing and body copying precede the invocation event.
    pub fn prepare(&self, bucket: &str, key: &str, request: &Request) -> hyper::Request<SdkBody> {
        let (method, bytes): (_, &[u8]) = match request {
            Request::Get {} => ("GET", &[]),
            Request::Head {} => ("HEAD", &[]),
            Request::Delete {} => ("DELETE", &[]),
            Request::Put { body } => ("PUT", body),
        };
        let url = format!("{}/{bucket}/{key}", self.endpoint);
        let signed = sign_request_headers_with_credentials(
            method,
            &url,
            bytes,
            [] as [(&str, &str); 0],
            self.credentials,
        );
        let mut builder = hyper::Request::builder().method(method).uri(url);
        for (name, value) in signed.headers() {
            builder = builder.header(name, value);
        }
        if method == "PUT" {
            builder = builder.header("content-length", bytes.len());
        }
        builder
            .body(SdkBody::from(bytes.to_vec()))
            .expect("signed request")
    }

    pub async fn send(&self, request: hyper::Request<SdkBody>, key: &str) -> Observation {
        let head = request.method() == hyper::Method::HEAD;
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut obs = Observation {
            outcome: Outcome::Lost {},
            status: None,
            request_id: None,
            host_id: None,
            issue: None,
        };
        let response = match timeout_at(deadline, self.client.request(request)).await {
            Ok(Ok(response)) => response,
            // Hyper failed to acquire a connection before dispatch. An outer
            // deadline, in contrast, may expire after the server accepted the write.
            Ok(Err(error)) if error.is_connect() => {
                obs.outcome = Outcome::Unsent {};
                obs.issue = Some("connect_error");
                return obs;
            }
            other => {
                obs.issue = Some(if other.is_err() {
                    "response_timeout"
                } else {
                    "transport_error"
                });
                return obs;
            }
        };
        let (parts, body) = response.into_parts();
        let status = parts.status.as_u16();
        obs.status = Some(status);
        obs.request_id = header(&parts.headers, "x-amz-request-id").ok().flatten();
        obs.host_id = header(&parts.headers, "x-amz-id-2").ok().flatten();
        let stream = ByteStream::from_body_1_x(body);
        match timeout_at(deadline, stream.collect()).await {
            Ok(Ok(bytes)) => match project(
                head,
                key,
                status,
                &parts.headers,
                bytes.into_bytes().to_vec(),
            ) {
                Ok(outcome) => obs.outcome = outcome,
                Err(reason) => {
                    obs.outcome = Outcome::InvalidResponse {};
                    obs.issue = Some(reason);
                }
            },
            other => {
                obs.outcome = Outcome::Truncated {};
                obs.issue = Some(if other.is_err() {
                    "body_timeout"
                } else {
                    "body_error"
                });
            }
        }
        obs
    }
}

fn header(headers: &HeaderMap, name: &str) -> Result<Option<String>, &'static str> {
    let mut values = headers.get_all(name).iter();
    let first = values.next();
    if values.next().is_some() {
        return Err("duplicate_header");
    }
    first
        .map(|v| v.to_str().map(str::to_owned).map_err(|_| "invalid_header"))
        .transpose()
}

fn project(
    head: bool,
    key: &str,
    status: u16,
    headers: &HeaderMap,
    mut body: Vec<u8>,
) -> Result<Outcome, &'static str> {
    let length = header(headers, "content-length")?
        .map(|s| s.parse::<u64>().map_err(|_| "invalid_length"))
        .transpose()?;
    if !head && length.is_some_and(|expected| expected != body.len() as u64) {
        return Err("length_mismatch");
    }
    let error = if status >= 400 && !head {
        let code = error_code(&body, key).ok_or("invalid_error_xml")?;
        body = vec![];
        Some(code)
    } else {
        None
    };
    if let Some(code) = header(headers, "x-amz-error-code")? {
        let expected = if head && status == 404 {
            Some("NoSuchKey")
        } else {
            error.as_deref()
        };
        if expected != Some(&code) {
            return Err("unexpected_error_code_header");
        }
    }
    Ok(Outcome::Http {
        status,
        body,
        length,
        etag: header(headers, "etag")?,
        error,
    })
}

fn error_code(bytes: &[u8], key: &str) -> Option<String> {
    let xml = std::str::from_utf8(bytes).ok()?;
    let code = top_level_error_field(xml, "Code")?;
    if code.is_empty() || (code == "NoSuchKey" && top_level_error_field(xml, "Key")? != key) {
        return None;
    }
    Some(code)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_get_requires_complete_error_for_this_key() {
        let headers = HeaderMap::new();
        let valid = b"<Error><Code>NoSuchKey</Code><Key>k</Key></Error>";
        assert!(matches!(
            project(false, "k", 404, &headers, valid.to_vec()),
            Ok(Outcome::Http { error: Some(code), body, .. }) if code == "NoSuchKey" && body.is_empty()
        ));
        for xml in [
            "<Error><Code>NoSuchKey</Code><Key>k</Key>",
            "<Error><Code>NoSuchKey</Code><Key>other</Key></Error>",
            "<Error><Code>NoSuchKey</Code><Key>k</Key><Key>k</Key></Error>",
            "<Error><Code>NoSuchKey</Code><Code>NoSuchKey</Code><Key>k</Key></Error>",
            "<Error><Key>k</Key></Error>",
        ] {
            assert_eq!(
                project(false, "k", 404, &headers, xml.as_bytes().to_vec()).unwrap_err(),
                "invalid_error_xml"
            );
        }
        let mut headers = headers;
        headers.insert("x-amz-error-code", "NoSuchBucket".parse().unwrap());
        for head in [true, false] {
            assert!(project(
                head,
                "k",
                404,
                &headers,
                if head { vec![] } else { valid.to_vec() }
            )
            .is_err());
        }
    }

    #[test]
    fn head_length_describes_the_object_and_get_length_describes_the_body() {
        let mut headers = HeaderMap::new();
        headers.insert("content-length", "3".parse().unwrap());
        headers.insert("etag", "\"abc\"".parse().unwrap());
        assert!(project(true, "k", 200, &headers, vec![]).is_ok());
        assert_eq!(
            project(false, "k", 200, &headers, vec![]).unwrap_err(),
            "length_mismatch"
        );
        headers.append("etag", "\"def\"".parse().unwrap());
        assert_eq!(
            project(false, "k", 200, &headers, vec![0; 3]).unwrap_err(),
            "duplicate_header"
        );
    }
}
