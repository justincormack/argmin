// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

/// Byte range parsing for HTTP Range requests (RFC 7233).
///
/// Only single-range support — S3 does not support multi-range requests.
use crate::error::ServerError;

/// Syntax failure, distinct from a valid range outside the object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MalformedRange;

/// A positive suffix on a zero-byte object selects the entire empty
/// object. It has no inclusive endpoints and carries no Content-Range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolvedRange {
    EmptyObject,
    Bytes { start: u64, end: u64 },
}

/// A parsed byte range from the Range header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ByteRange {
    /// bytes=start-end (inclusive on both ends)
    Range { start: u64, end: u64 },
    /// bytes=start-
    FromStart { start: u64 },
    /// bytes=-N (last N bytes)
    Suffix { length: u64 },
}

impl std::fmt::Display for ByteRange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Range { start, end } => write!(f, "bytes={start}-{end}"),
            Self::FromStart { start } => write!(f, "bytes={start}-"),
            Self::Suffix { length } => write!(f, "bytes=-{length}"),
        }
    }
}

impl ByteRange {
    /// Parse a Range header value (e.g. "bytes=0-99", "bytes=100-", "bytes=-50").
    ///
    /// Only supports a single range. Returns an error for multi-range or malformed values.
    pub fn parse(header: &str) -> Result<Self, MalformedRange> {
        // S3 accepts only unsigned decimal offsets representable by a signed
        // 64-bit integer. Invalid syntax makes GET ignore the entire header.
        Self::parse_with(header, |digits| {
            if !digits.as_bytes().first()?.is_ascii_digit() {
                return None;
            }
            digits.parse::<u64>().ok().filter(|&n| n <= i64::MAX as u64)
        })
    }

    fn parse_with(
        header: &str,
        offset: impl Fn(&str) -> Option<u64>,
    ) -> Result<Self, MalformedRange> {
        let (before, after) = header
            .strip_prefix("bytes=")
            .and_then(|spec| spec.split_once('-'))
            .ok_or(MalformedRange)?;
        match (before, after) {
            ("", "") => Err(MalformedRange),
            ("", length) => Ok(Self::Suffix {
                length: offset(length).ok_or(MalformedRange)?,
            }),
            (start, "") => Ok(Self::FromStart {
                start: offset(start).ok_or(MalformedRange)?,
            }),
            (start, end) => {
                let start = offset(start).ok_or(MalformedRange)?;
                let end = offset(end).ok_or(MalformedRange)?;
                if start > end {
                    return Err(MalformedRange);
                }
                Ok(Self::Range { start, end })
            }
        }
    }

    /// Resolve against the authorized object size. Only unsatisfiable
    /// ranges return `None`. Byte endpoints are inclusive.
    pub fn resolve(self, object_size: u64) -> Option<ResolvedRange> {
        match self {
            Self::Suffix { length: 0 } => None,
            Self::Suffix { .. } if object_size == 0 => Some(ResolvedRange::EmptyObject),
            Self::Suffix { length } => Some(ResolvedRange::Bytes {
                start: object_size.saturating_sub(length),
                end: object_size - 1,
            }),
            Self::Range { start, end } if start <= end && start < object_size => {
                Some(ResolvedRange::Bytes {
                    start,
                    end: end.min(object_size - 1),
                })
            }
            Self::FromStart { start } if start < object_size => Some(ResolvedRange::Bytes {
                start,
                end: object_size - 1,
            }),
            Self::Range { .. } | Self::FromStart { .. } => None,
        }
    }
}

/// Parse an `x-amz-copy-source-range` header value.
///
/// AWS only allows the `bytes=start-end` form for copy-source-range (no suffix
/// or open-ended ranges). Returns `(start, end)` inclusive on success.
/// Malformed values produce `InvalidArgument` to match AWS/Ceph behavior.
pub fn parse_copy_source_range(header: &str) -> Result<(u64, u64), ServerError> {
    const MESSAGE: &str = "The x-amz-copy-source-range value must be of the form bytes=first-last where first and last are the zero-based offsets of the first and last bytes to copy";
    let range = ByteRange::parse_with(header, |s| s.parse().ok()).map_err(|_| {
        ServerError::InvalidArgument {
            reason: MESSAGE.to_string(),
        }
    })?;
    match range {
        ByteRange::Range { start, end } => Ok((start, end)),
        _ => Err(ServerError::InvalidArgument {
            reason: MESSAGE.to_string(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── parse ──────────────────────────────────────────────────────

    #[test]
    fn parse_range() {
        assert_eq!(
            ByteRange::parse("bytes=0-99").unwrap(),
            ByteRange::Range { start: 0, end: 99 }
        );
    }

    #[test]
    fn parse_from_start() {
        assert_eq!(
            ByteRange::parse("bytes=100-").unwrap(),
            ByteRange::FromStart { start: 100 }
        );
    }

    #[test]
    fn parse_suffix() {
        assert_eq!(
            ByteRange::parse("bytes=-50").unwrap(),
            ByteRange::Suffix { length: 50 }
        );
    }

    #[test]
    fn parse_rejects_no_bytes_prefix() {
        assert!(ByteRange::parse("0-99").is_err());
    }

    #[test]
    fn parse_rejects_multi_range() {
        assert!(ByteRange::parse("bytes=0-50, 100-150").is_err());
    }

    #[test]
    fn parse_rejects_start_greater_than_end() {
        assert!(ByteRange::parse("bytes=100-50").is_err());
    }

    #[test]
    fn parse_rejects_empty_range() {
        assert!(ByteRange::parse("bytes=-").is_err());
    }

    #[test]
    fn parse_zero_suffix() {
        assert_eq!(
            ByteRange::parse("bytes=-0").unwrap(),
            ByteRange::Suffix { length: 0 }
        );
    }

    #[test]
    fn resolve_zero_suffix_unsatisfiable() {
        let r = ByteRange::Suffix { length: 0 };
        assert_eq!(r.resolve(100), None);
    }

    #[test]
    fn parse_rejects_non_numeric() {
        assert!(ByteRange::parse("bytes=abc-def").is_err());
    }

    #[test]
    fn display_range() {
        assert_eq!(
            ByteRange::Range { start: 0, end: 99 }.to_string(),
            "bytes=0-99"
        );
        assert_eq!(
            ByteRange::FromStart { start: 100 }.to_string(),
            "bytes=100-"
        );
        assert_eq!(ByteRange::Suffix { length: 50 }.to_string(), "bytes=-50");
    }

    #[test]
    fn parse_single_byte() {
        assert_eq!(
            ByteRange::parse("bytes=0-0").unwrap(),
            ByteRange::Range { start: 0, end: 0 }
        );
    }

    // ── resolve ────────────────────────────────────────────────────

    #[test]
    fn resolve_range_within_bounds() {
        let r = ByteRange::Range { start: 0, end: 99 };
        assert_eq!(
            r.resolve(200),
            Some(ResolvedRange::Bytes { start: 0, end: 99 })
        );
    }

    #[test]
    fn resolve_range_clamps_end() {
        let r = ByteRange::Range { start: 0, end: 999 };
        assert_eq!(
            r.resolve(100),
            Some(ResolvedRange::Bytes { start: 0, end: 99 })
        );
    }

    #[test]
    fn resolve_range_unsatisfiable() {
        let r = ByteRange::Range {
            start: 200,
            end: 300,
        };
        assert_eq!(r.resolve(100), None);
    }

    #[test]
    fn resolve_from_start() {
        let r = ByteRange::FromStart { start: 50 };
        assert_eq!(
            r.resolve(100),
            Some(ResolvedRange::Bytes { start: 50, end: 99 })
        );
    }

    #[test]
    fn resolve_from_start_unsatisfiable() {
        let r = ByteRange::FromStart { start: 100 };
        assert_eq!(r.resolve(100), None);
    }

    #[test]
    fn resolve_suffix() {
        let r = ByteRange::Suffix { length: 20 };
        assert_eq!(
            r.resolve(100),
            Some(ResolvedRange::Bytes { start: 80, end: 99 })
        );
    }

    #[test]
    fn resolve_suffix_exceeds_size() {
        let r = ByteRange::Suffix { length: 999 };
        assert_eq!(
            r.resolve(100),
            Some(ResolvedRange::Bytes { start: 0, end: 99 })
        );
    }

    #[test]
    fn resolve_zero_size_object() {
        let r = ByteRange::Range { start: 0, end: 0 };
        assert_eq!(r.resolve(0), None);

        let r = ByteRange::FromStart { start: 0 };
        assert_eq!(r.resolve(0), None);

        assert_eq!(ByteRange::Suffix { length: 0 }.resolve(0), None);
        for length in [1, 999] {
            assert_eq!(
                ByteRange::Suffix { length }.resolve(0),
                Some(ResolvedRange::EmptyObject)
            );
        }
    }
}
