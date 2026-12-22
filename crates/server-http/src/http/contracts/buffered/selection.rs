// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! GET selection is complete before an object can be opened. Only the
//! coordinator can decide whether a valid selection fits the actual object.

use super::*;
use crate::range::ByteRange;
use http::header::{self, HeaderName, HeaderValue};
use server_core::error::GetSelectionError;

#[derive(Debug)]
pub(in crate::http) enum Rejection {
    RangeWithPart,
    PartNumber(String),
    AnonymousOverride,
    OverrideEncoding {
        parameter: &'static str,
        value: String,
    },
    ChecksumMode(ChecksumModeError),
    ExpectedOwner(String),
}

impl Rejection {
    pub(in crate::http) fn kind(&self) -> GetSelectionError {
        match self {
            Self::RangeWithPart => GetSelectionError::RangeWithPart,
            Self::PartNumber(_) => GetSelectionError::PartNumber,
            Self::AnonymousOverride => GetSelectionError::AnonymousOverride,
            Self::OverrideEncoding { .. } => GetSelectionError::OverrideEncoding,
            Self::ChecksumMode(ChecksumModeError::Invalid) => {
                GetSelectionError::InvalidChecksumMode
            }
            Self::ChecksumMode(ChecksumModeError::Duplicate(_)) => {
                GetSelectionError::DuplicateChecksumMode
            }
            Self::ExpectedOwner(_) => GetSelectionError::ExpectedOwner,
        }
    }
}

impl From<Rejection> for GetValidationError {
    fn from(error: Rejection) -> Self {
        Self::Selection(error)
    }
}

/// GET accepts at most one case-insensitive ENABLED field. Omission
/// leaves checksum headers unrequested.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::http) enum GetChecksumMode {
    Omitted,
    Enabled,
}

#[derive(Debug)]
pub(in crate::http) enum ChecksumModeError {
    Invalid,
    Duplicate(String),
}

impl From<ChecksumModeError> for GetValidationError {
    fn from(error: ChecksumModeError) -> Self {
        Self::Selection(Rejection::ChecksumMode(error))
    }
}

impl GetChecksumMode {
    pub(super) fn parse(req: &S3Request) -> Result<Self, ChecksumModeError> {
        let mut values = req.header_values("x-amz-checksum-mode");
        let Some(first) = values.next() else {
            return Ok(Self::Omitted);
        };
        // Duplicates precede value validation. A comma in a single field
        // is part of its value and does not make it a repeated field.
        if values.next().is_some() {
            let raw = req
                .raw_header_values("x-amz-checksum-mode")
                .nth(1)
                .unwrap_or_default();
            return Err(ChecksumModeError::Duplicate(request::latin1_header_text(
                raw,
            )));
        }
        if first.eq_ignore_ascii_case("ENABLED") {
            Ok(Self::Enabled)
        } else {
            Err(ChecksumModeError::Invalid)
        }
    }
}

pub(super) enum Selection {
    Full,
    Range(ByteRange),
    Part(PartNumber),
}

pub(super) struct PartNumber(u32);

impl PartNumber {
    pub(super) fn get(self) -> u32 {
        self.0
    }

    fn parse(value: &str) -> Option<Self> {
        // GET accepts a leading plus, leading zeroes and decimal digits
        // representable by one UTF-16 code unit. Superscripts and digits
        // requiring surrogate pairs do not participate.
        fn digit(ch: char) -> Option<u32> {
            if ch.is_ascii() {
                return ch.to_digit(10);
            }
            // Unicode Decimal_Number blocks in the basic multilingual plane.
            const ZEROES: &[u32] = &[
                0x660, 0x6f0, 0x7c0, 0x966, 0x9e6, 0xa66, 0xae6, 0xb66, 0xbe6, 0xc66, 0xce6, 0xd66,
                0xde6, 0xe50, 0xed0, 0xf20, 0x1040, 0x1090, 0x17e0, 0x1810, 0x1946, 0x19d0, 0x1a80,
                0x1a90, 0x1b50, 0x1bb0, 0x1c40, 0x1c50, 0xa620, 0xa8d0, 0xa900, 0xa9d0, 0xa9f0,
                0xaa50, 0xabf0, 0xff10,
            ];
            ZEROES
                .iter()
                .find_map(|&zero| (ch as u32).checked_sub(zero).filter(|&d| d < 10))
        }

        let digits = value.strip_prefix('+').unwrap_or(value);
        let n = digits.chars().try_fold(0u32, |n, ch| {
            let n = n * 10 + digit(ch)?;
            (n <= crate::coordinator::MAX_MULTIPART_PARTS as u32).then_some(n)
        })?;
        (n != 0).then_some(Self(n))
    }
}

impl Selection {
    pub(super) fn parse(req: &S3Request) -> Result<Self, Rejection> {
        let range = req.header("range");
        if let Some(part) = req.query_param_lossy("partNumber") {
            if range.is_some() {
                return Err(Rejection::RangeWithPart);
            }
            return PartNumber::parse(&part)
                .map(Self::Part)
                .ok_or_else(|| Rejection::PartNumber(part.into_owned()));
        }
        Ok(match range.and_then(|raw| ByteRange::parse(raw).ok()) {
            Some(range) => Self::Range(range),
            None => Self::Full,
        })
    }
}

/// Only the six permitted names and validated Latin-1 values can reach
/// authorization. Anonymous requests cannot enable any overrides.
pub(super) struct RequestedOverrides(Vec<(HeaderName, HeaderValue)>);

impl RequestedOverrides {
    pub(super) fn parse(req: &S3Request) -> Result<Self, Rejection> {
        // Order also determines which unrepresentable value is reported.
        const HEADERS: &[(&str, HeaderName)] = &[
            ("response-cache-control", header::CACHE_CONTROL),
            ("response-content-disposition", header::CONTENT_DISPOSITION),
            ("response-content-encoding", header::CONTENT_ENCODING),
            ("response-content-language", header::CONTENT_LANGUAGE),
            ("response-content-type", header::CONTENT_TYPE),
            ("response-expires", header::EXPIRES),
        ];
        let mut headers = Vec::new();
        for (parameter, name) in HEADERS {
            // All occurrences must be representable, including later values
            // that cannot replace the first one on a successful response.
            for (index, value) in req.query_params_lossy(parameter).into_iter().enumerate() {
                if value.chars().any(|ch| ch > '\u{ff}') {
                    return Err(Rejection::OverrideEncoding {
                        parameter,
                        value: value.into_owned(),
                    });
                }
                if index == 0 {
                    let bytes: Vec<_> = value
                        .chars()
                        .map(|ch| {
                            let byte = ch as u8;
                            if byte.is_ascii_control() && byte != b'\t' {
                                b' '
                            } else {
                                byte
                            }
                        })
                        .collect();
                    let value = HeaderValue::from_bytes(&bytes)
                        .expect("all prohibited header octets replaced");
                    headers.push((name.clone(), value));
                }
            }
        }
        Ok(Self(headers))
    }

    pub(super) fn authorize(self, mode: AuthMode) -> Result<Overrides, Rejection> {
        if !self.0.is_empty() && mode == AuthMode::Anonymous {
            return Err(Rejection::AnonymousOverride);
        }
        Ok(Overrides(self.0))
    }
}

#[derive(Default)]
pub(in crate::http::contracts) struct Overrides(Vec<(HeaderName, HeaderValue)>);

impl Overrides {
    pub(in crate::http::contracts) fn apply(self, headers: &mut http::HeaderMap) {
        for (name, value) in self.0 {
            headers.insert(name, value);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn response_headers(query: &str) -> http::HeaderMap {
        let req = S3Request::new_for_test(
            http::Method::GET,
            "/bucket/key",
            query,
            http::HeaderMap::new(),
            Vec::new(),
            0,
        );
        let mut headers = http::HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        );
        RequestedOverrides::parse(&req)
            .unwrap()
            .authorize(AuthMode::HeaderSigV4)
            .unwrap()
            .apply(&mut headers);
        headers
    }

    #[test]
    fn response_overrides_apply_valid_values() {
        let cases = [
            (
                "response-content-type=text%2Fplain",
                "Content-Type",
                "text/plain",
            ),
            (
                "response-content-disposition=attachment%3B%20filename%3D%22test.txt%22",
                "Content-Disposition",
                "attachment; filename=\"test.txt\"",
            ),
            ("response-content-encoding=gzip", "Content-Encoding", "gzip"),
            (
                "response-content-language=en-US",
                "Content-Language",
                "en-US",
            ),
            (
                "response-cache-control=max-age%3D60",
                "Cache-Control",
                "max-age=60",
            ),
            (
                "response-expires=Mon%2C%2015%20Jan%202024%2012%3A30%3A45%20GMT",
                "Expires",
                "Mon, 15 Jan 2024 12:30:45 GMT",
            ),
        ];

        for (query, header_name, expected) in cases {
            let headers = response_headers(query);
            assert_eq!(
                headers.get(header_name).map(|v| v.to_str().unwrap()),
                Some(expected)
            );
        }
    }

    #[test]
    fn response_overrides_sanitize_or_ignore_invalid_values() {
        let cases = [
            (
                "response-content-type=text%2Fplain%0D%0AInjected%3A%20x",
                "Content-Type",
                Some("text/plain  Injected: x"),
            ),
            (
                "response-content-disposition=attachment%0D%0AInjected%3A%20x",
                "Content-Disposition",
                Some("attachment  Injected: x"),
            ),
            (
                "response-content-encoding=gzip%0D%0AInjected%3A%20x",
                "Content-Encoding",
                Some("gzip  Injected: x"),
            ),
            (
                "response-content-language=en-US%0D%0AInjected%3A%20x",
                "Content-Language",
                Some("en-US  Injected: x"),
            ),
            (
                "response-cache-control=max-age%3D60%0D%0AInjected%3A%20x",
                "Cache-Control",
                Some("max-age=60  Injected: x"),
            ),
            ("response-expires=not-a-date", "Expires", Some("not-a-date")),
        ];

        for (query, header_name, expected) in cases {
            let headers = response_headers(query);
            assert_eq!(
                headers.get(header_name).map(|v| v.to_str().unwrap()),
                expected
            );
        }
    }

    #[test]
    fn preserves_latin1_octets_and_sanitizes_control_bytes() {
        let headers = response_headers("response-content-type=a%C3%A9%00b%7Fc%09d");
        assert_eq!(headers[header::CONTENT_TYPE].as_bytes(), b"a\xe9 b c\td");
    }
}
