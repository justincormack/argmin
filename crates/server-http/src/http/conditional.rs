// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

/// HTTP header parsing for conditional request types.
///
/// Extracts `ReadCondition`, `WriteCondition`, and `DeleteCondition` from
/// raw S3 request headers. The core condition types and evaluation logic
/// live in `crate::conditional`; this module handles only the HTTP boundary.
use crate::conditional::{
    DeleteCondition, EtagMatchList, ReadCondition, SpecificEtag, WriteCondition,
};
use crate::error::ServerError;
use crate::http::request::S3Request;
use crate::http::response::parse_http_date;

/// Extract read conditions from an S3 request's headers.
pub fn read_condition_from_headers(req: &S3Request) -> ReadCondition {
    ReadCondition {
        if_match: req
            .header("if-match")
            .map(|_| EtagMatchList::from_header_values(req.header_values("if-match"))),
        if_none_match: req
            .header("if-none-match")
            .map(|_| EtagMatchList::from_header_values(req.header_values("if-none-match"))),
        if_modified_since: req.header("if-modified-since").and_then(parse_http_date),
        if_unmodified_since: req.header("if-unmodified-since").and_then(parse_http_date),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WriteConditionError {
    EmptyIfMatch,
    IfMatch,
    IfNoneMatch,
    Both,
}

impl WriteConditionError {
    pub(super) fn header(self) -> &'static str {
        match self {
            Self::EmptyIfMatch | Self::IfMatch => "If-Match",
            Self::IfNoneMatch => "If-None-Match",
            Self::Both => "If-Match,If-None-Match",
        }
    }
}

/// Keep the invalid header combination, never its value. In particular an
/// empty entity tag must not acquire a conditional execution subject.
pub(super) fn parse_put_condition(req: &S3Request) -> Result<WriteCondition, WriteConditionError> {
    match parse_write_condition(req)? {
        WriteCondition::IfMatch(etag) if etag.as_str().is_empty() => {
            Err(WriteConditionError::EmptyIfMatch)
        }
        condition => Ok(condition),
    }
}

fn parse_write_condition(req: &S3Request) -> Result<WriteCondition, WriteConditionError> {
    use WriteConditionError as E;
    match (req.header("if-match"), req.header("if-none-match")) {
        (None, None) => Ok(WriteCondition::None),
        (None, Some(value)) if value.trim() == "*" => Ok(WriteCondition::IfNoneMatchStar),
        (None, Some(_)) => Err(E::IfNoneMatch),
        (Some(value), None) => {
            let etag = SpecificEtag::new(value.to_string()).map_err(|_| E::IfMatch)?;
            if etag.as_str() == "*" {
                return Err(E::IfMatch);
            }
            Ok(WriteCondition::IfMatch(etag))
        }
        (Some(_), Some(_)) => Err(E::Both),
    }
}

/// Copy, multipart completion and POST retain their own validation order.
pub fn write_condition_from_headers(req: &S3Request) -> Result<WriteCondition, ServerError> {
    parse_write_condition(req).map_err(|_| ServerError::NotImplemented {
        feature: "A header you provided implies functionality that is not implemented".to_owned(),
    })
}

/// Extract delete conditions from an S3 request's headers.
///
/// AWS S3 only supports `If-Match` on `DeleteObject` (general-purpose buckets).
/// `x-amz-if-match-last-modified-time` and `x-amz-if-match-size` are
/// directory-bucket-only features and return 501 `NotImplemented`.
pub fn delete_condition_from_headers(req: &S3Request) -> Result<DeleteCondition, ServerError> {
    if req.header("x-amz-if-match-last-modified-time").is_some() {
        return Err(ServerError::NotImplemented {
            feature: "A header you provided implies functionality that is not implemented"
                .to_string(),
        });
    }
    if req.header("x-amz-if-match-size").is_some() {
        return Err(ServerError::NotImplemented {
            feature: "A header you provided implies functionality that is not implemented"
                .to_string(),
        });
    }
    if req.header_count("if-match") > 1 {
        return Err(ServerError::InvalidRequest {
            reason: "Duplicate header name found: If-Match".to_string(),
        });
    }
    if req
        .header("if-match")
        .is_some_and(|value| value.trim().is_empty())
    {
        return Err(ServerError::DeleteObjectEmptyIfMatch);
    }
    Ok(match req.header("if-match") {
        Some(val) => DeleteCondition::IfMatch(EtagMatchList::from_delete_header_value(val)),
        None => DeleteCondition::None,
    })
}

/// Extract copy-source conditions from an S3 request's `x-amz-copy-source-if-*` headers.
pub fn copy_source_condition_from_headers(req: &S3Request) -> ReadCondition {
    ReadCondition {
        if_match: req.header("x-amz-copy-source-if-match").map(|_| {
            EtagMatchList::from_header_values(req.header_values("x-amz-copy-source-if-match"))
        }),
        if_none_match: req.header("x-amz-copy-source-if-none-match").map(|_| {
            EtagMatchList::from_header_values(req.header_values("x-amz-copy-source-if-none-match"))
        }),
        if_modified_since: req
            .header("x-amz-copy-source-if-modified-since")
            .and_then(parse_http_date),
        if_unmodified_since: req
            .header("x-amz-copy-source-if-unmodified-since")
            .and_then(parse_http_date),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::request::S3Request;

    fn make_req_with_headers(headers: Vec<(&str, &str)>) -> S3Request {
        S3Request::new_for_test(
            http::Method::GET,
            "/",
            "",
            crate::http::request::header_map_from_owned(
                headers
                    .into_iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
            ),
            vec![],
            0,
        )
    }

    #[test]
    fn read_repeated_etag_headers_extend_one_match_list() {
        let req = make_req_with_headers(vec![
            ("if-match", "\"wrong\""),
            ("if-match", "\"matching\""),
            ("if-none-match", "\"matching\""),
            ("if-none-match", "\"wrong\""),
        ]);
        let cond = read_condition_from_headers(&req);
        assert!(cond.if_match.unwrap().matches("\"matching\""));
        assert!(cond.if_none_match.unwrap().matches("\"matching\""));
    }

    #[test]
    fn copy_source_repeated_etag_headers_extend_one_match_list() {
        let req = make_req_with_headers(vec![
            ("x-amz-copy-source-if-match", "\"wrong\""),
            ("x-amz-copy-source-if-match", "\"matching\""),
            ("x-amz-copy-source-if-none-match", "\"matching\""),
            ("x-amz-copy-source-if-none-match", "\"wrong\""),
        ]);
        let cond = copy_source_condition_from_headers(&req);
        assert!(cond.if_match.unwrap().matches("\"matching\""));
        assert!(cond.if_none_match.unwrap().matches("\"matching\""));
    }

    // ── Write condition validation (501 rejection) ────────────────────

    #[test]
    fn write_if_match_wildcard_returns_not_implemented() {
        let req = make_req_with_headers(vec![("if-match", "*")]);
        let err = write_condition_from_headers(&req).unwrap_err();
        assert!(matches!(err, ServerError::NotImplemented { .. }));
    }

    #[test]
    fn write_if_none_match_specific_etag_returns_not_implemented() {
        let req = make_req_with_headers(vec![("if-none-match", "\"abcdef1234567890\"")]);
        let err = write_condition_from_headers(&req).unwrap_err();
        assert!(matches!(err, ServerError::NotImplemented { .. }));
    }

    #[test]
    fn write_if_match_specific_etag_accepted() {
        let req = make_req_with_headers(vec![("if-match", "\"abcdef1234567890\"")]);
        assert!(write_condition_from_headers(&req).is_ok());
    }

    #[test]
    fn write_if_match_quoted_star_returns_not_implemented() {
        let req = make_req_with_headers(vec![("if-match", "\"*\"")]);
        let err = write_condition_from_headers(&req).unwrap_err();
        assert!(matches!(err, ServerError::NotImplemented { .. }));
    }

    #[test]
    fn write_if_none_match_star_accepted() {
        let req = make_req_with_headers(vec![("if-none-match", "*")]);
        assert!(write_condition_from_headers(&req).is_ok());
    }

    #[test]
    fn write_both_if_match_and_if_none_match_rejected() {
        let req = make_req_with_headers(vec![
            ("if-match", "\"abcdef1234567890\""),
            ("if-none-match", "*"),
        ]);
        let err = write_condition_from_headers(&req).unwrap_err();
        assert!(matches!(err, ServerError::NotImplemented { .. }));
    }

    #[test]
    fn write_if_match_masks_unsupported_if_none_match_rejected() {
        // If-Match present alongside If-None-Match: <specific-etag> should still
        // reject the unsupported If-None-Match form, not silently drop it.
        let req = make_req_with_headers(vec![
            ("if-match", "\"abcdef1234567890\""),
            ("if-none-match", "\"1111111111111111\""),
        ]);
        let err = write_condition_from_headers(&req).unwrap_err();
        // Should be NotImplemented (unsupported If-None-Match form), not InvalidRequest
        assert!(matches!(err, ServerError::NotImplemented { .. }));
    }

    // ── Delete condition validation (501 rejection) ────────────────────

    #[test]
    fn delete_if_match_last_modified_time_returns_not_implemented() {
        let req = make_req_with_headers(vec![(
            "x-amz-if-match-last-modified-time",
            "Thu, 01 Jan 2026 00:00:00 GMT",
        )]);
        let err = delete_condition_from_headers(&req).unwrap_err();
        assert!(matches!(err, ServerError::NotImplemented { .. }));
    }

    #[test]
    fn delete_if_match_size_returns_not_implemented() {
        let req = make_req_with_headers(vec![("x-amz-if-match-size", "100")]);
        let err = delete_condition_from_headers(&req).unwrap_err();
        assert!(matches!(err, ServerError::NotImplemented { .. }));
    }

    #[test]
    fn delete_if_match_accepted() {
        let req = make_req_with_headers(vec![("if-match", "\"abcdef1234567890\"")]);
        assert!(delete_condition_from_headers(&req).is_ok());
    }
}
