// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

/// Canonical request construction per AWS SigV4 spec.
use crate::encoding::{hex_encode_lower, hex_val, percent_decode_lossy};

/// SHA-256 hash as lowercase hex string.
pub fn sha256_hex(data: &[u8]) -> String {
    hex_encode_lower(&checksum::sha256::digest(data))
}

/// Percent-encode a value per SigV4 rules (RFC 3986 unreserved chars only).
/// Encodes everything except A-Z, a-z, 0-9, '-', '_', '.', '~'.
pub fn uri_encode(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                encoded.push(byte as char);
            }
            _ => {
                encoded.push('%');
                encoded.push(HEX_UPPER[(byte >> 4) as usize] as char);
                encoded.push(HEX_UPPER[(byte & 0x0f) as usize] as char);
            }
        }
    }
    encoded
}

/// Percent-encode a URI path, preserving '/' separators.
///
/// This preserves any existing %XX sequences verbatim to avoid double-encoding
/// already-encoded bytes in the raw request path.
pub fn uri_encode_path(path: &str) -> String {
    let bytes = path.as_bytes();
    let mut encoded = String::with_capacity(path.len());
    let mut i = 0;
    while i < bytes.len() {
        let byte = bytes[i];
        if byte == b'/' {
            encoded.push('/');
            i += 1;
            continue;
        }
        if byte == b'%'
            && i + 2 < bytes.len()
            && hex_val(bytes[i + 1]).is_some()
            && hex_val(bytes[i + 2]).is_some()
        {
            encoded.push('%');
            encoded.push(bytes[i + 1] as char);
            encoded.push(bytes[i + 2] as char);
            i += 3;
            continue;
        }
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                encoded.push(byte as char);
            }
            _ => {
                encoded.push('%');
                encoded.push(HEX_UPPER[(byte >> 4) as usize] as char);
                encoded.push(HEX_UPPER[(byte & 0x0f) as usize] as char);
            }
        }
        i += 1;
    }
    encoded
}

/// Build the canonical request string per SigV4 spec.
///
/// Parameters:
/// - `method`: HTTP method (e.g. "GET", "PUT")
/// - `uri`: URI path (e.g. "/mybucket/mykey")
/// - `query`: Canonical query string (sorted key=value pairs joined by &)
/// - `headers`: Canonical headers string (lowercase key:trimmed-value\n for each)
/// - `signed_headers`: Semicolon-separated list of signed header names
/// - `body_hash`: SHA-256 hex hash of the request body
pub fn canonical_request(
    method: &str,
    uri: &str,
    query: &str,
    headers: &str,
    signed_headers: &str,
    body_hash: &str,
) -> String {
    format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        method,
        uri_encode_path(uri),
        query,
        headers,
        signed_headers,
        body_hash
    )
}

/// Canonical request bytes for HTTP header values that are not UTF-8.
pub fn canonical_request_bytes(
    method: &str,
    uri: &str,
    query: &str,
    headers: &[u8],
    signed_headers: &str,
    body_hash: &str,
) -> Vec<u8> {
    let mut result = format!("{}\n{}\n{}\n", method, uri_encode_path(uri), query).into_bytes();
    result.extend_from_slice(headers);
    result.extend_from_slice(format!("\n{signed_headers}\n{body_hash}").as_bytes());
    result
}

/// Canonicalize signed header values as wire octets. SigV4 whitespace is ASCII.
pub fn canonical_headers_bytes(headers: &[(&str, &[u8])]) -> Vec<u8> {
    let mut sorted = headers.to_vec();
    sorted.sort_by_key(|(name, _)| *name);
    let mut result = Vec::new();
    let mut i = 0;
    while i < sorted.len() {
        let name = sorted[i].0;
        result.extend_from_slice(name.as_bytes());
        result.push(b':');
        loop {
            let value = sorted[i].1;
            let start = value
                .iter()
                .position(|byte| *byte != b' ' && *byte != b'\t')
                .unwrap_or(value.len());
            let end = value
                .iter()
                .rposition(|byte| *byte != b' ' && *byte != b'\t')
                .map_or(start, |last| last + 1);
            let mut previous_space = false;
            for &byte in &value[start..end] {
                if byte == b' ' || byte == b'\t' {
                    if !previous_space {
                        result.push(b' ');
                    }
                    previous_space = true;
                } else {
                    result.push(byte);
                    previous_space = false;
                }
            }
            i += 1;
            if i == sorted.len() || sorted[i].0 != name {
                break;
            }
            result.push(b',');
        }
        result.push(b'\n');
    }
    result
}

/// Build the canonical headers string from a list of (name, value) pairs.
/// Sorts by header name, combines duplicate headers with comma-separated values,
/// and collapses interior whitespace per the SigV4 spec.
pub fn canonical_headers(headers: &[(&str, &str)]) -> String {
    // Sort by header name. sort_by_key is a STABLE sort in Rust, so
    // duplicate header values retain their original request order as
    // required by SigV4.
    let mut sorted: Vec<(&str, &str)> = headers.to_vec();
    sorted.sort_by_key(|(name, _)| *name);

    let mut result = String::new();
    let mut i = 0;
    while i < sorted.len() {
        let name = sorted[i].0;
        result.push_str(name);
        result.push(':');
        // Collect all values for this header name
        result.push_str(&normalize_header_value(sorted[i].1));
        i += 1;
        while i < sorted.len() && sorted[i].0 == name {
            result.push(',');
            result.push_str(&normalize_header_value(sorted[i].1));
            i += 1;
        }
        result.push('\n');
    }
    result
}

/// Trim leading/trailing HTTP whitespace and collapse interior runs to a
/// single space, matching S3's SigV4 canonical request.
fn normalize_header_value(value: &str) -> String {
    let trimmed = value.trim_matches([' ', '\t']);
    let mut result = String::with_capacity(trimmed.len());
    let mut prev_was_space = false;
    for ch in trimmed.chars() {
        if ch == ' ' || ch == '\t' {
            if !prev_was_space {
                result.push(' ');
                prev_was_space = true;
            }
        } else {
            result.push(ch);
            prev_was_space = false;
        }
    }
    result
}

/// Build the canonical query string from raw query string.
/// Per SigV4: percent-decode raw pairs first, then re-encode with SigV4 rules.
/// This avoids double-encoding when the incoming URL already has %XX sequences.
pub fn canonical_query_string(query: &str) -> String {
    if query.is_empty() {
        return String::new();
    }
    let mut pairs: Vec<(String, String)> = query
        .split('&')
        .filter(|s| !s.is_empty())
        .map(|pair| {
            let mut parts = pair.splitn(2, '=');
            let key = parts.next().unwrap_or("");
            let val = parts.next().unwrap_or("");
            (
                uri_encode(&percent_decode(key)),
                uri_encode(&percent_decode(val)),
            )
        })
        .collect();
    pairs.sort();
    pairs
        .iter()
        .map(|(k, v)| format!("{}={}", k, v))
        .collect::<Vec<_>>()
        .join("&")
}

/// Percent-decode a string (RFC 3986). Does NOT treat + as space.
///
/// AWS S3 canonicalizes percent-decoded invalid UTF-8 through U+FFFD rather
/// than rejecting it or preserving the invalid bytes. This lossy conversion
/// is therefore intentional: changing it would alter SigV4 verification.
/// `test_presigned_invalid_utf8_query_value_matches_replacement_character`
/// pins the behavior against both AWS and the local server.
fn percent_decode(s: &str) -> String {
    percent_decode_lossy(s).into_owned()
}

/// Build the string-to-sign per SigV4 spec.
///
/// Parameters:
/// - `timestamp`: ISO 8601 timestamp (e.g. "20130524T000000Z")
/// - `scope`: Credential scope string (e.g. "20130524/us-east-1/s3/aws4_request")
/// - `canonical_request_hash`: SHA-256 hex hash of the canonical request
pub fn string_to_sign(timestamp: &str, scope: &str, canonical_request_hash: &str) -> String {
    format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        timestamp, scope, canonical_request_hash
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Iso8601UtcOptions {
    pub trim_whitespace: bool,
    pub require_fixed_width_fields: bool,
}

pub fn parse_iso8601_utc_seconds_with_options(
    value: &str,
    options: Iso8601UtcOptions,
) -> Option<u64> {
    let value = if options.trim_whitespace {
        value.trim()
    } else {
        value
    };

    let datetime = value.strip_suffix('Z')?;
    let (datetime, fractional) = datetime
        .split_once('.')
        .map_or((datetime, None), |(prefix, suffix)| (prefix, Some(suffix)));
    if fractional.is_some_and(|part| !part.bytes().all(|b| b.is_ascii_digit())) {
        return None;
    }

    let (date, time) = datetime.split_once('T')?;
    let (year, month, day) = parse_iso8601_date(date, options.require_fixed_width_fields)?;
    let (hour, minute, second) = parse_iso8601_time(time, options.require_fixed_width_fields)?;
    u64::try_from(date_time_to_epoch_seconds(
        year, month, day, hour, minute, second,
    )?)
    .ok()
}

/// Parse an ISO instant with an explicit UTC offset at millisecond precision.
/// Negative instants are valid dates, distinct from malformed input.
pub fn parse_iso8601_instant_millis(value: &str) -> Option<i128> {
    let (date, clock) = value.split_once(['T', 't'])?;
    let (clock, offset) = match clock.strip_suffix(['Z', 'z']) {
        Some(utc) => (utc, 0),
        None => {
            let (local, zone) = clock.split_at(clock.rfind(['+', '-'])?);
            (local, parse_iso8601_offset(zone)?)
        }
    };
    let (time, fraction) = clock.split_once('.').unwrap_or((clock, ""));
    if fraction.len() > 9 {
        return None;
    }
    let (year_month, day) = date.rsplit_once('-')?;
    let (year, month) = year_month.rsplit_once('-')?;
    let digits = year.strip_prefix(['+', '-']).unwrap_or(year);
    let width = match year.as_bytes().first()? {
        b'+' => 5..=10,
        b'-' => 4..=10,
        _ => 4..=4,
    };
    if !width.contains(&digits.len())
        || !digits.bytes().all(|b| b.is_ascii_digit())
        || month.len() != 2
        || day.len() != 2
        || !time.bytes().all(|b| b.is_ascii_digit() || b == b':')
    {
        return None;
    }
    let parsed_year = year.parse::<i64>().ok()?;
    if (parsed_year == 0 && year.starts_with('-')) || parsed_year.unsigned_abs() > 1_000_000_000 {
        return None;
    }
    let month = parse_fixed_width_u32_ascii(month.as_bytes())?;
    let day = parse_fixed_width_u32_ascii(day.as_bytes())?;
    let (hour, minute, second) = parse_iso8601_time(time, true)?;
    // ISO end of day and leap seconds normalize to the next midnight
    // and the last representable second of the day respectively.
    let (hour, second, carry) = match (hour, minute, second) {
        (24, 0, 0) if fraction.bytes().all(|b| b == b'0') => (0, 0, 86_400),
        (23, 59, 60) => (23, 59, 0),
        _ => (hour, second, 0),
    };
    let local = date_time_to_epoch_seconds(parsed_year, month, day, hour, minute, second)?;
    Some(i128::from(local + carry - offset) * 1000 + fractional_millis(fraction)?)
}

fn fractional_millis(fraction: &str) -> Option<i128> {
    if !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(
        fraction
            .bytes()
            .zip([100, 10, 1])
            .map(|(digit, weight)| i128::from(digit - b'0') * weight)
            .sum(),
    )
}

/// S3 normalizes RetainUntilDate in PutObjectRetention XML as a lenient
/// calendar. In particular, second 60 carries into the following minute.
/// Ordinary PUT headers have different leap-second and range rules.
pub fn parse_retention_xml_millis(value: &str) -> Option<i128> {
    let (date, clock) = value.split_once('T')?;
    let (year_month, day) = date.rsplit_once('-')?;
    let (year, month) = year_month.rsplit_once('-')?;
    let digits = year.strip_prefix('-').unwrap_or(year);
    if !(4..=10).contains(&digits.len()) || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let year = year.parse::<i64>().ok()?;
    if year == 0 || year.unsigned_abs() > 1_000_000_000 {
        return None;
    }

    let (clock, zone) = clock.split_at(clock.find(['Z', '+', '-']).unwrap_or(clock.len()));
    let offset = retention_xml_offset(zone)?;
    let (clock, millis) = match clock.split_once('.') {
        Some((_, "")) => return None,
        Some((clock, fraction)) => (clock, fractional_millis(fraction)?),
        None => (clock, 0),
    };
    let (hour, rest) = clock.split_once(':')?;
    let (minute, second) = rest.split_once(':')?;

    // Normalize the month first, then count from the first day of that
    // month. Both zero and overflowing fields can cross year boundaries.
    let component = |raw: &str| {
        if raw.is_empty() {
            return None;
        }
        parse_fixed_width_u32_ascii(raw.as_bytes()).map(i64::from)
    };
    let month = component(month)? - 1;
    let year = year + month.div_euclid(12);
    let month = u32::try_from(month.rem_euclid(12) + 1).ok()?;
    let days = date_to_days_i64(year, month, 1)? + component(day)? - 1;
    let seconds = component(hour)? * 3600 + component(minute)? * 60 + component(second)?;
    Some((i128::from(days) * 86_400 + i128::from(seconds - offset)) * 1000 + millis)
}

fn retention_xml_offset(zone: &str) -> Option<i64> {
    // AWS uses UTC when the zone is missing and stops parsing at a literal Z.
    let sign = match zone.as_bytes().first() {
        None | Some(b'Z') => return Some(0),
        Some(b'+') => 1,
        Some(b'-') => -1,
        _ => return None,
    };
    // XML accepts both HH:mm and HHmm, with arithmetic overflow of minutes.
    let (hours, minutes) = match &zone.as_bytes()[1..] {
        [a, b, b':', c, d] | [a, b, c, d] => ([*a, *b], [*c, *d]),
        _ => return None,
    };
    let hours = parse_fixed_width_u32_ascii(&hours)?;
    let minutes = parse_fixed_width_u32_ascii(&minutes)?;
    Some(sign * i64::from(hours * 3600 + minutes * 60))
}

fn parse_iso8601_offset(zone: &str) -> Option<i64> {
    let sign = match zone.as_bytes().first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let mut fields = zone[1..].split(':');
    let pair = |part: &str| {
        if part.len() != 2 {
            return None;
        }
        parse_fixed_width_u32_ascii(part.as_bytes())
    };
    let hours = pair(fields.next()?)?;
    let minutes = pair(fields.next()?)?;
    let seconds = pair(fields.next().unwrap_or("00"))?;
    if fields.next().is_some() || minutes > 59 || seconds > 59 {
        return None;
    }
    let offset = hours * 3600 + minutes * 60 + seconds;
    (offset <= 18 * 3600).then_some(sign * i64::from(offset))
}

fn parse_iso8601_date(date: &str, require_fixed_width_fields: bool) -> Option<(i64, u32, u32)> {
    let mut parts = date.split('-');
    let year_part = parts.next()?;
    let month_part = parts.next()?;
    let day_part = parts.next()?;
    if parts.next().is_some() {
        return None;
    }

    if require_fixed_width_fields
        && (year_part.len() != 4 || month_part.len() != 2 || day_part.len() != 2)
    {
        return None;
    }

    let year = year_part.parse::<i64>().ok()?;
    let month = month_part.parse::<u32>().ok()?;
    let day = day_part.parse::<u32>().ok()?;
    Some((year, month, day))
}

fn parse_iso8601_time(time: &str, require_fixed_width_fields: bool) -> Option<(u32, u32, u32)> {
    let mut parts = time.split(':');
    let hour_part = parts.next()?;
    let minute_part = parts.next()?;
    let second_part = parts.next()?;
    if parts.next().is_some() {
        return None;
    }

    if require_fixed_width_fields
        && (hour_part.len() != 2 || minute_part.len() != 2 || second_part.len() != 2)
    {
        return None;
    }

    let hour = hour_part.parse::<u32>().ok()?;
    let minute = minute_part.parse::<u32>().ok()?;
    let second = second_part.parse::<u32>().ok()?;
    Some((hour, minute, second))
}

fn date_time_to_epoch_seconds(
    year: i64,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
) -> Option<i64> {
    let max_day = days_in_month_i64(year, month)?;
    if day == 0 || day > max_day || hour > 23 || minute > 59 || second > 59 {
        return None;
    }

    let days = date_to_days_i64(year, month, day)?;
    days.checked_mul(86_400)?
        .checked_add(i64::from(hour) * 3_600)?
        .checked_add(i64::from(minute) * 60)?
        .checked_add(i64::from(second))
}

fn days_in_month_i64(year: i64, month: u32) -> Option<u32> {
    Some(match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_i64(year) => 29,
        2 => 28,
        _ => return None,
    })
}

fn date_to_days_i64(year: i64, month: u32, day: u32) -> Option<i64> {
    let year = year.checked_sub(i64::from(month <= 2))?;
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let yoe = year.checked_sub(era.checked_mul(400)?)?;
    let month = i64::from(month);
    let day = i64::from(day);
    let month_offset = month.checked_add(if month > 2 { -3 } else { 9 })?;
    let doy = month_offset
        .checked_mul(153)?
        .checked_add(2)?
        .checked_div(5)?
        .checked_add(day)?
        .checked_sub(1)?;
    let doe = yoe
        .checked_mul(365)?
        .checked_add(yoe / 4)?
        .checked_sub(yoe / 100)?
        .checked_add(doy)?;
    era.checked_mul(146097)?
        .checked_add(doe)?
        .checked_sub(719468)
}

fn is_leap_i64(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

/// Parse an ISO 8601 SigV4 timestamp ("YYYYMMDDTHHMMSSz") into Unix epoch seconds.
/// Returns None if the format is invalid.
pub fn parse_amz_date(ts: &str) -> Option<u64> {
    let bytes = ts.as_bytes();
    // Expected format: "20130524T000000Z" (exactly 16 ASCII bytes)
    if bytes.len() != 16 || bytes[8] != b'T' || bytes[15] != b'Z' {
        return None;
    }
    let days = parse_yyyymmdd_ascii(&bytes[0..8])?;
    let hour = parse_fixed_width_u32_ascii(&bytes[9..11])?;
    let min = parse_fixed_width_u32_ascii(&bytes[11..13])?;
    let sec = parse_fixed_width_u32_ascii(&bytes[13..15])?;

    if hour > 23 || min > 59 || sec > 59 {
        return None;
    }

    Some(days * 86400 + hour as u64 * 3600 + min as u64 * 60 + sec as u64)
}

pub(crate) fn parse_amz_date_stamp(date_stamp: &str) -> Option<u64> {
    parse_yyyymmdd_ascii(date_stamp.as_bytes())
}

pub(crate) fn amz_date_matches_date_stamp(timestamp: &str, date_stamp: &str) -> bool {
    parse_amz_date(timestamp).is_some()
        && parse_amz_date_stamp(date_stamp).is_some()
        && timestamp.as_bytes().get(..8) == Some(date_stamp.as_bytes())
}

fn parse_yyyymmdd_ascii(bytes: &[u8]) -> Option<u64> {
    if bytes.len() != 8 {
        return None;
    }

    let year = parse_fixed_width_u32_ascii(&bytes[0..4])?;
    let month = parse_fixed_width_u32_ascii(&bytes[4..6])?;
    let day = parse_fixed_width_u32_ascii(&bytes[6..8])?;
    days_since_epoch(year, month, day)
}

/// Days from 1970-01-01 to the given date.
fn days_since_epoch(year: u32, month: u32, day: u32) -> Option<u64> {
    if year < 1970 {
        return None;
    }
    if !(1..=12).contains(&month) {
        return None;
    }
    // Cumulative days before each month (non-leap)
    const MONTH_DAYS: [u32; 12] = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
    const DAYS_PER_MONTH: [u32; 12] = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];

    let mut max_day = DAYS_PER_MONTH[(month - 1) as usize];
    if month == 2 && is_leap(year) {
        max_day += 1;
    }
    if day == 0 || day > max_day {
        return None;
    }

    let mut days: u64 = 0;
    // Full years
    for y in 1970..year {
        days += if is_leap(y) { 366 } else { 365 };
    }
    // Months in current year
    days += MONTH_DAYS[(month - 1) as usize] as u64;
    // Leap day adjustment
    if month > 2 && is_leap(year) {
        days += 1;
    }
    days += (day - 1) as u64;
    Some(days)
}

fn is_leap(y: u32) -> bool {
    y.is_multiple_of(4) && (!y.is_multiple_of(100) || y.is_multiple_of(400))
}

fn parse_fixed_width_u32_ascii(bytes: &[u8]) -> Option<u32> {
    let mut value = 0u32;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        value = value.checked_mul(10)?.checked_add(u32::from(b - b'0'))?;
    }
    Some(value)
}

const HEX_UPPER: &[u8; 16] = b"0123456789ABCDEF";

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn sha256_empty() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn uri_encode_simple() {
        assert_eq!(uri_encode("hello"), "hello");
        assert_eq!(uri_encode("hello world"), "hello%20world");
        assert_eq!(uri_encode("a+b=c"), "a%2Bb%3Dc");
    }

    #[test]
    fn uri_encode_preserves_unreserved() {
        assert_eq!(uri_encode("test-file_name.txt~"), "test-file_name.txt~");
    }

    #[test]
    fn uri_encode_unicode() {
        // UTF-8 bytes get percent-encoded
        assert_eq!(uri_encode("\u{00e9}"), "%C3%A9");
    }

    #[test]
    fn uri_encode_path_preserves_slashes() {
        assert_eq!(uri_encode_path("/bucket/my key"), "/bucket/my%20key");
    }

    #[test]
    fn uri_encode_path_preserves_percent_encoding() {
        assert_eq!(uri_encode_path("/bucket/1999%23"), "/bucket/1999%23");
        assert_eq!(uri_encode_path("/bucket/%2f"), "/bucket/%2f");
    }

    #[test]
    fn canonical_query_string_sorts() {
        assert_eq!(canonical_query_string("b=2&a=1"), "a=1&b=2");
    }

    #[test]
    fn canonical_query_string_empty() {
        assert_eq!(canonical_query_string(""), "");
    }

    #[test]
    fn canonical_query_string_encodes() {
        assert_eq!(canonical_query_string("key=val ue"), "key=val%20ue");
    }

    #[test]
    fn canonical_headers_sorts_by_name() {
        let headers = [
            ("x-amz-date", "20130524T000000Z"),
            ("host", "example.com"),
            ("content-type", "text/plain"),
        ];
        let result = canonical_headers(&headers);
        assert_eq!(
            result,
            "content-type:text/plain\nhost:example.com\nx-amz-date:20130524T000000Z\n"
        );
    }

    #[test]
    fn canonical_header_octets_preserve_non_utf8_signed_values() {
        let headers = [
            ("x-bad", b" \xff\t a  b \t".as_slice()),
            ("host", b"example.com".as_slice()),
            ("x-bad", b"\xff".as_slice()),
        ];
        assert_eq!(
            canonical_headers_bytes(&headers),
            b"host:example.com\nx-bad:\xff a b,\xff\n"
        );

        let valid = [("x-bad", "  \u{e9}\t a  b  "), ("host", "example.com")];
        let as_bytes = valid
            .iter()
            .map(|(name, value)| (*name, value.as_bytes()))
            .collect::<Vec<_>>();
        assert_eq!(
            canonical_headers_bytes(&as_bytes),
            canonical_headers(&valid).as_bytes()
        );
    }

    #[test]
    fn canonical_headers_combines_duplicates() {
        let headers = [
            ("host", "example.com"),
            ("x-amz-meta-tag", "alpha"),
            ("x-amz-meta-tag", "beta"),
        ];
        let result = canonical_headers(&headers);
        assert_eq!(result, "host:example.com\nx-amz-meta-tag:alpha,beta\n");
    }

    #[test]
    fn canonical_headers_trims_whitespace() {
        let headers = [
            ("host", "  example.com  "),
            ("content-type", " text/plain "),
        ];
        let result = canonical_headers(&headers);
        assert_eq!(result, "content-type:text/plain\nhost:example.com\n");
    }

    #[test]
    fn canonical_headers_collapses_interior_whitespace() {
        let headers = [
            ("host", "example.com"),
            ("x-amz-meta-desc", "  hello   world  foo  "),
        ];
        let result = canonical_headers(&headers);
        assert_eq!(
            result,
            "host:example.com\nx-amz-meta-desc:hello world foo\n"
        );
    }

    #[test]
    fn canonical_headers_normalizes_tabs() {
        let headers = [
            ("host", "example.com"),
            ("x-amz-meta-desc", "\thello\t \tworld\t"),
        ];
        let result = canonical_headers(&headers);
        assert_eq!(result, "host:example.com\nx-amz-meta-desc:hello world\n");
    }

    #[test]
    fn canonical_query_string_no_double_encode() {
        // prefix=photos%2F should NOT become prefix=photos%252F
        assert_eq!(
            canonical_query_string("prefix=photos%2F"),
            "prefix=photos%2F"
        );
    }

    #[test]
    fn canonical_query_string_pre_encoded_mixed() {
        // Mix of encoded and unencoded values
        assert_eq!(
            canonical_query_string("key=hello%20world&b=2&a=1"),
            "a=1&b=2&key=hello%20world"
        );
    }

    #[test]
    fn parse_amz_date_valid() {
        // 2013-05-24 00:00:00 UTC
        let epoch = parse_amz_date("20130524T000000Z").unwrap();
        // Known: 2013-05-24 is day 15849 since 1970-01-01
        assert_eq!(epoch, 1369353600);
    }

    #[test]
    fn parse_amz_date_with_time() {
        let epoch = parse_amz_date("20130524T120000Z").unwrap();
        assert_eq!(epoch, 1369353600 + 12 * 3600);
    }

    #[test]
    fn iso_instant_accepts_explicit_offsets_and_truncates_to_millis() {
        for (input, millis) in [
            ("1970-01-01T01:30:00+01:30", 0),
            ("+01970-01-01T00:00:00.001Z", 1),
            ("-0001-01-01T00:00:00Z", -62_198_755_200_000),
            ("1969-12-31t23:59:59.5z", -500),
            ("1970-01-01T00:00:00.123456789-00:00:01", 1123),
            ("1970-01-01T18:00:00+18:00", 0),
            ("1970-01-01T24:00:00.000Z", 86_400_000),
            ("1970-01-01T23:59:60Z", 86_399_000),
        ] {
            assert_eq!(parse_iso8601_instant_millis(input), Some(millis), "{input}");
        }
        for input in [
            "1970-01-01T00:00:00",
            "1970-01-01T00:00:00+01",
            "+1970-01-01T00:00:00Z",
            "-0000-01-01T00:00:00Z",
            "1970-01-01T00:00:00+18:00:01",
            "1970-01-01T00:00:00-00:60",
            "1970-01-01T00:00:00.1234567890Z",
            "1970-01-01T24:00:00.1Z",
            "1970-01-01T01:59:60Z",
            "1970-02-29T00:00:00Z",
            "1970-01-01T+1:00:00Z",
        ] {
            assert_eq!(parse_iso8601_instant_millis(input), None, "{input}");
        }
    }

    #[test]
    fn retention_xml_carries_overflow_without_relaxing_put_headers() {
        let leap = "1970-01-01T23:59:60.999999Z";
        assert_eq!(parse_iso8601_instant_millis(leap), Some(86_399_999));
        assert_eq!(parse_retention_xml_millis(leap), Some(86_400_999));
        for (input, expected) in [
            ("1970-01-01T12:00:60Z", "1970-01-01T12:01:00Z"),
            ("1970-01-01T24:00:00.1Z", "1970-01-02T00:00:00.100Z"),
            ("1970-01-01T25:00:00Z", "1970-01-02T01:00:00Z"),
            ("1970-01-01T99:99:99.1Z", "1970-01-05T04:40:39.100Z"),
            ("1970-01-01T00:00:00-00:60", "1970-01-01T01:00:00Z"),
            ("1970-01-01T00:00:00+99:99", "1969-12-27T19:21:00Z"),
            ("1970-1-1T0:0:0+0130", "1969-12-31T22:30:00Z"),
            ("2000-02-30T00:00:00Z", "2000-03-01T00:00:00Z"),
            ("2100-02-30T00:00:00Z", "2100-03-02T00:00:00Z"),
            ("2001-13-01T00:00:00Z", "2002-01-01T00:00:00Z"),
            ("2001-00-00T00:00:00Z", "2000-11-30T00:00:00Z"),
            ("2001-01-01T00:00:00Z+08:00", "2001-01-01T00:00:00Z"),
        ] {
            let expected = parse_iso8601_instant_millis(expected).unwrap();
            assert_eq!(parse_retention_xml_millis(input), Some(expected), "{input}");
            assert_eq!(parse_iso8601_instant_millis(input), None, "{input}");
        }
        for input in [
            "1970-01-01T00:00:00+01:00:00",
            "1970-01-01T00:00:00+1:00",
            "1970-01-01T00:00:00-00",
            "1970-01-01T00:00:00.Z",
            "1970-01-01T00:00:-1Z",
            "1970-01-01T00::00Z",
            "1970-01-01T00:00:00z",
            "1970--01T00:00:00Z",
            "1970-01-01T00:00:9999999999999999999999Z",
        ] {
            assert_eq!(parse_retention_xml_millis(input), None, "{input}");
        }
    }

    #[test]
    fn parse_iso8601_utc_seconds_strict_fixed_width() {
        let epoch = parse_iso8601_utc_seconds_with_options(
            "2025-01-01T00:00:00.123Z",
            Iso8601UtcOptions {
                trim_whitespace: false,
                require_fixed_width_fields: true,
            },
        )
        .unwrap();
        assert_eq!(epoch, 1735689600);
        assert!(parse_iso8601_utc_seconds_with_options(
            "2025-1-1T0:0:0Z",
            Iso8601UtcOptions {
                trim_whitespace: false,
                require_fixed_width_fields: true,
            },
        )
        .is_none());
    }

    #[test]
    fn parse_iso8601_utc_seconds_permissive_trimmed() {
        let epoch = parse_iso8601_utc_seconds_with_options(
            " 2025-1-1T0:0:0Z ",
            Iso8601UtcOptions {
                trim_whitespace: true,
                require_fixed_width_fields: false,
            },
        )
        .unwrap();
        assert_eq!(epoch, 1735689600);
    }

    #[test]
    fn parse_iso8601_utc_seconds_rejects_invalid_fractional_and_pre_epoch() {
        assert!(parse_iso8601_utc_seconds_with_options(
            "2025-01-01T00:00:00.xyzZ",
            Iso8601UtcOptions {
                trim_whitespace: false,
                require_fixed_width_fields: true,
            },
        )
        .is_none());
        assert!(parse_iso8601_utc_seconds_with_options(
            "1969-12-31T23:59:59Z",
            Iso8601UtcOptions {
                trim_whitespace: false,
                require_fixed_width_fields: true,
            },
        )
        .is_none());
    }

    #[test]
    fn parse_iso8601_utc_seconds_rejects_overflowing_year_math() {
        assert!(parse_iso8601_utc_seconds_with_options(
            "72000020000000000-2-2T0:0:0Z",
            Iso8601UtcOptions {
                trim_whitespace: true,
                require_fixed_width_fields: false,
            },
        )
        .is_none());
        assert!(date_to_days_i64(72_000_020_000_000_000, 2, 2).is_none());
    }

    #[test]
    fn parse_amz_date_stamp_valid() {
        assert_eq!(parse_amz_date_stamp("20130524"), Some(15849));
    }

    #[test]
    fn parse_amz_date_stamp_invalid() {
        assert!(parse_amz_date_stamp("2013052").is_none());
        assert!(parse_amz_date_stamp("2013052X").is_none());
        assert!(parse_amz_date_stamp("20131324").is_none());
        assert!(parse_amz_date_stamp("20130431").is_none());
    }

    #[test]
    fn amz_date_matches_date_stamp_requires_valid_and_matching_inputs() {
        assert!(amz_date_matches_date_stamp("20130524T000000Z", "20130524"));
        assert!(!amz_date_matches_date_stamp("20130524T000000Z", "20130525"));
        assert!(!amz_date_matches_date_stamp("20130524T000000Z", "2013052X"));
        assert!(!amz_date_matches_date_stamp("bad", "20130524"));
    }

    #[test]
    fn parse_amz_date_invalid_format() {
        assert!(parse_amz_date("").is_none());
        assert!(parse_amz_date("2013-05-24T00:00:00Z").is_none());
        assert!(parse_amz_date("not-a-timestamp").is_none());
        assert!(parse_amz_date("20130524T000000").is_none()); // missing Z
        assert!(parse_amz_date("20130524X000000Z").is_none()); // bad separator
        assert!(parse_amz_date("20130524T000000X").is_none()); // bad suffix
    }

    #[test]
    fn parse_amz_date_invalid_values() {
        assert!(parse_amz_date("20131324T000000Z").is_none()); // month 13
        assert!(parse_amz_date("20130532T000000Z").is_none()); // day 32
        assert!(parse_amz_date("20130431T000000Z").is_none()); // Apr 31
        assert!(parse_amz_date("20130524T250000Z").is_none()); // hour 25
    }

    #[test]
    fn parse_amz_date_rejects_non_ascii_boundary_case() {
        assert!(parse_amz_date("2025010éT000000Z").is_none());
    }

    // ── Property-based tests ────────────────────────────────────────

    fn normalize_value_ref(value: &str) -> String {
        let trimmed = value.trim_matches([' ', '\t']);
        let mut result = String::with_capacity(trimmed.len());
        let mut prev_was_space = false;
        for ch in trimmed.chars() {
            if ch == ' ' || ch == '\t' {
                if !prev_was_space {
                    result.push(' ');
                    prev_was_space = true;
                }
            } else {
                result.push(ch);
                prev_was_space = false;
            }
        }
        result
    }

    fn parse_canonical_headers(s: &str) -> Vec<(String, Vec<String>)> {
        let mut out: Vec<(String, Vec<String>)> = Vec::new();
        for line in s.split('\n') {
            if line.is_empty() {
                continue;
            }
            let mut parts = line.splitn(2, ':');
            let name = parts.next().unwrap_or("").to_string();
            let value = parts.next().unwrap_or("");
            let values = value.split(',').map(|v| v.to_string()).collect::<Vec<_>>();
            out.push((name, values));
        }
        out
    }

    #[test]
    fn parse_amz_date_boundary_valid() {
        // Month 1, day 1, time 00:00:00
        assert!(parse_amz_date("19700101T000000Z").is_some());
        // Month 12, day 31, time 23:59:59
        assert!(parse_amz_date("20251231T235959Z").is_some());
    }

    #[test]
    fn parse_amz_date_month_zero() {
        assert!(parse_amz_date("20250024T000000Z").is_none());
    }

    #[test]
    fn parse_amz_date_day_zero() {
        assert!(parse_amz_date("20250100T000000Z").is_none());
    }

    #[test]
    fn parse_amz_date_hour_24() {
        assert!(parse_amz_date("20250101T240000Z").is_none());
    }

    #[test]
    fn parse_amz_date_min_60() {
        assert!(parse_amz_date("20250101T006000Z").is_none());
    }

    #[test]
    fn parse_amz_date_sec_60() {
        assert!(parse_amz_date("20250101T000060Z").is_none());
    }

    #[test]
    fn parse_amz_date_before_1970() {
        assert!(parse_amz_date("19690101T000000Z").is_none());
    }

    #[test]
    fn uri_encode_path_percent_at_end() {
        // % at end of string without enough following chars
        assert_eq!(uri_encode_path("/a%"), "/a%25");
        assert_eq!(uri_encode_path("/a%2"), "/a%252");
    }

    #[test]
    fn uri_encode_path_invalid_percent_hex() {
        // %ZZ is not valid hex — should be re-encoded
        assert_eq!(uri_encode_path("/a%ZZ"), "/a%25ZZ");
    }

    #[test]
    fn uri_encode_path_non_ascii_byte() {
        // Non-unreserved ASCII byte that's not % or /
        assert_eq!(uri_encode_path("/hello world"), "/hello%20world");
        assert_eq!(uri_encode_path("/a+b"), "/a%2Bb");
    }

    #[test]
    fn percent_decode_upper_and_lower_hex() {
        assert_eq!(percent_decode("%2f"), "/");
        assert_eq!(percent_decode("%2F"), "/");
    }

    #[test]
    fn percent_decode_percent_at_end() {
        assert_eq!(percent_decode("abc%"), "abc%");
        assert_eq!(percent_decode("abc%2"), "abc%2");
    }

    #[test]
    fn percent_decode_invalid_hex() {
        assert_eq!(percent_decode("%GG"), "%GG");
    }

    #[test]
    fn hex_val_boundaries() {
        assert_eq!(hex_val(b'/'), None); // just before '0'
        assert_eq!(hex_val(b':'), None); // just after '9'
        assert_eq!(hex_val(b'`'), None); // just before 'a'
        assert_eq!(hex_val(b'g'), None); // just after 'f'
        assert_eq!(hex_val(b'@'), None); // just before 'A'
        assert_eq!(hex_val(b'G'), None); // just after 'F'
    }

    #[test]
    fn is_leap_coverage() {
        assert!(is_leap(2000)); // divisible by 400
        assert!(!is_leap(1900)); // divisible by 100 but not 400
        assert!(is_leap(2024)); // divisible by 4 but not 100
        assert!(!is_leap(2023)); // not divisible by 4
    }

    #[test]
    fn days_since_epoch_leap_year_feb() {
        // 2024-03-01 should include the leap day
        let days_mar1 = days_since_epoch(2024, 3, 1).unwrap();
        let days_feb28 = days_since_epoch(2024, 2, 28).unwrap();
        assert_eq!(days_mar1 - days_feb28, 2); // Feb 29 + Mar 1
    }

    #[test]
    fn canonical_headers_empty() {
        assert_eq!(canonical_headers(&[]), "");
    }

    #[test]
    fn canonical_query_string_key_only_no_equals() {
        assert_eq!(canonical_query_string("lifecycle"), "lifecycle=");
    }

    proptest! {
        #[test]
        fn prop_canonical_query_order_independent(
            pairs in proptest::collection::vec(
                (
                    proptest::string::string_regex(r"[A-Za-z0-9._~% -]{0,16}").unwrap(),
                    proptest::string::string_regex(r"[A-Za-z0-9._~% -]{0,16}").unwrap(),
                ),
                0..=16
            ),
        ) {
            let make_query = |pairs: &[(String, String)]| {
                pairs
                    .iter()
                    .map(|(k, v)| format!("{k}={v}"))
                    .collect::<Vec<_>>()
                    .join("&")
            };

            let mut reversed = pairs.clone();
            reversed.reverse();

            let q1 = make_query(&pairs);
            let q2 = make_query(&reversed);
            prop_assert_eq!(canonical_query_string(&q1), canonical_query_string(&q2));
        }

        #[test]
        fn prop_canonical_query_no_double_encode(
            pairs in proptest::collection::vec(
                (
                    proptest::string::string_regex(r"[A-Za-z0-9._~ -]{0,16}").unwrap(),
                    proptest::string::string_regex(r"[A-Za-z0-9._~ -]{0,16}").unwrap(),
                ),
                0..=16
            ),
        ) {
            let make_query = |pairs: &[(String, String)]| {
                pairs
                    .iter()
                    .map(|(k, v)| format!("{k}={v}"))
                    .collect::<Vec<_>>()
                    .join("&")
            };

            let raw = make_query(&pairs);
            let encoded_pairs: Vec<(String, String)> = pairs
                .iter()
                .map(|(k, v)| (uri_encode(k), uri_encode(v)))
                .collect();
            let encoded = make_query(&encoded_pairs);

            prop_assert_eq!(canonical_query_string(&raw), canonical_query_string(&encoded));
        }

        #[test]
        fn prop_canonical_headers_sorted_and_stable(
            headers in proptest::collection::vec(
                (
                    proptest::string::string_regex(r"[a-z0-9-]{1,16}").unwrap(),
                    proptest::string::string_regex(r"[A-Za-z0-9 \t]{0,32}").unwrap(),
                ),
                0..=32
            ),
        ) {
            let canonical = canonical_headers(
                &headers.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect::<Vec<_>>()
            );
            let parsed = parse_canonical_headers(&canonical);

            // Names must be sorted ascending.
            for w in parsed.windows(2) {
                prop_assert!(w[0].0 <= w[1].0);
            }

            // For each header name, values must appear in original order after normalization.
            let mut expected: std::collections::BTreeMap<String, Vec<String>> = std::collections::BTreeMap::new();
            for (name, value) in &headers {
                expected.entry(name.clone()).or_default().push(normalize_value_ref(value));
            }

            for (name, values) in parsed {
                let exp = expected.remove(&name).unwrap_or_default();
                prop_assert_eq!(values, exp);
            }
        }
    }
}
