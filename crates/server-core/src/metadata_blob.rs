// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! C2 metadata blob: stored in the object metadata DB row.
//!
//! V2 stores decoded Unicode metadata. V1 only accepted Latin-1. The
//! surrounding storage protocols carry this independently versioned blob
//! as opaque bytes. Its framing is unchanged.
//! ```text
//! metadata_len: u32 LE    — total blob length INCLUDING this 4-byte field
//! format_version: u8      — 2
//! entry_count: u16 LE     — number of key-value pairs
//! for each entry:
//!   key_len: u16 LE
//!   key: [u8; key_len]    — UTF-8
//!   val_len: u16 LE
//!   val: [u8; val_len]    — UTF-8
//! ```

use crate::error::ServerError;
use std::borrow::Cow;
use std::collections::HashMap;

mod encoded_word;

/// S3 first maps each HTTP octet to its Latin-1 code point. The limit
/// applies to the UTF-8 size of that text before RFC 2047 decoding.
fn metadata_text(value: &[u8]) -> impl Iterator<Item = char> + '_ {
    value.iter().copied().map(char::from)
}

pub fn user_metadata_value_size(value: &str) -> usize {
    user_metadata_value_size_bytes(value.as_bytes())
}

pub fn user_metadata_value_size_bytes(value: &[u8]) -> usize {
    metadata_text(value).map(char::len_utf8).sum()
}

const FORMAT_VERSION: u8 = 2;
/// Minimum blob size: 4 (len) + 1 (version) + 2 (count) = 7 bytes
const MIN_BLOB_SIZE: usize = 7;
pub const USER_METADATA_SIZE_LIMIT: usize = 2 * 1024;

/// Only the error XML renderer needs the submitted word.
pub struct RejectedWord(String);

impl std::fmt::Debug for RejectedWord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[redacted]")
    }
}

impl RejectedWord {
    pub fn argument_value(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, thiserror::Error)]
pub enum UserMetadataError {
    #[error("metadata value for '{0}' contains invalid header bytes")]
    InvalidValue(String),
    #[error("metadata entry for '{0}' is not canonical")]
    InvalidEntry(String),
    #[error("Invalid header value.")]
    InvalidEncoding { name: String, value: RejectedWord },
    #[error("nonempty metadata word decoded to no bytes")]
    EmptyDecodedWord,
}

/// Decoded text may contain characters that cannot appear in an HTTP
/// header. Response builders must select a safe wire representation.
///
/// ```compile_fail,E0616
/// use server_core::metadata_blob::MetadataEntry;
/// fn raw_header(entry: &MetadataEntry) -> &str {
///     &entry.value
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataEntry {
    pub key: String,
    // Logical decoded text, never a wire header. Only response_value
    // may select how this text is represented in an HTTP response.
    value: String,
}

/// S3 chooses different RFC 2047 split points for GET and HEAD.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetadataRead {
    Get,
    Head,
}

impl MetadataEntry {
    /// Select the representation after all repeated fields have been joined.
    /// Plain text flattens line breaks. Encoded words preserve their bytes
    /// without placing literal CR or LF on the wire.
    pub fn response_value(&self, read: MetadataRead) -> Cow<'_, str> {
        if !self
            .value
            .bytes()
            .all(|b| matches!(b, b'\t' | b'\r' | b'\n' | b' '..=b'~'))
        {
            Cow::Owned(encoded_word::encode(&self.value, read))
        } else if self.value.contains(['\r', '\n']) {
            Cow::Owned(self.value.replace(['\r', '\n'], " "))
        } else {
            Cow::Borrowed(&self.value)
        }
    }
}

/// Metadata blob containing user-specified `x-amz-meta-*` headers only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataBlob {
    entries: Vec<MetadataEntry>,
}

/// Check if a string contains bytes invalid in HTTP headers:
/// ASCII control characters (0x00-0x1F) and DEL (0x7F). Non-ASCII
/// printable bytes (>= 0x80) are allowed (AWS accepts unicode metadata).
fn has_invalid_header_bytes(s: &[u8]) -> bool {
    s.iter().any(|b| *b < 0x20 || *b == 0x7f)
}

fn is_header_name_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

fn metadata_key_is_canonical(key: &str) -> bool {
    key.starts_with("x-amz-meta-")
        && key
            .bytes()
            .all(|byte| is_header_name_token_byte(byte) && !byte.is_ascii_uppercase())
}

impl MetadataBlob {
    /// Create an empty metadata blob.
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    /// Build a metadata blob from request headers.
    /// Extracts only `x-amz-meta-*` headers.
    /// Rejects control characters in raw fields before decoding. Logical
    /// values can contain controls, which are handled by the response encoder.
    ///
    /// After SigV4 verification, interpret each field's octets as Latin-1,
    /// decode any RFC 2047 words once, then join repeated fields with commas.
    ///
    /// References:
    /// - <https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingMetadata.html>
    /// - RFC 9110 §5.5 (obs-text in field values)
    /// - RFC 2047 (MIME encoded-words in headers)
    pub fn from_headers(headers: &[(&str, &str)]) -> Result<Self, ServerError> {
        Self::from_header_iter(headers.iter().copied()).map_err(|error| {
            ServerError::InvalidRequest {
                reason: error.to_string(),
            }
        })
    }

    pub fn from_header_iter<'a, I>(headers: I) -> Result<Self, UserMetadataError>
    where
        I: IntoIterator<Item = (&'a str, &'a str)>,
    {
        Self::from_wire_header_iter(
            headers
                .into_iter()
                .map(|(name, value)| (name, value.as_bytes())),
        )
    }

    pub fn from_wire_header_iter<'a, I>(headers: I) -> Result<Self, UserMetadataError>
    where
        I: IntoIterator<Item = (&'a str, &'a [u8])>,
    {
        let mut entries = Vec::<MetadataEntry>::new();
        let mut positions = HashMap::<String, usize>::new();
        for (name, value) in headers {
            let lower = name.to_ascii_lowercase();
            if !lower.starts_with("x-amz-meta-") {
                continue;
            }
            if has_invalid_header_bytes(value) {
                return Err(UserMetadataError::InvalidValue(lower));
            }
            if !metadata_key_is_canonical(&lower) {
                return Err(UserMetadataError::InvalidEntry(lower));
            }
            let decoded = encoded_word::decode(metadata_text(value).collect()).map_err(
                |error| match error {
                    encoded_word::Error::Unsupported => UserMetadataError::InvalidEncoding {
                        name: lower.clone(),
                        value: RejectedWord(metadata_text(value).collect()),
                    },
                    encoded_word::Error::EmptyDecodedWord => UserMetadataError::EmptyDecodedWord,
                },
            )?;
            if let Some(&pos) = positions.get(&lower) {
                entries[pos].value.push(',');
                entries[pos].value.push_str(&decoded);
            } else {
                positions.insert(lower.clone(), entries.len());
                entries.push(MetadataEntry {
                    key: lower,
                    value: decoded,
                });
            }
        }
        Ok(Self { entries })
    }

    /// Serialize the storage-owned nested representation.
    pub(crate) fn serialize(&self) -> Result<Vec<u8>, ServerError> {
        // Validate field widths before serializing
        if self.entries.len() > u16::MAX as usize {
            return Err(ServerError::MetadataBlobError {
                reason: format!(
                    "too many metadata entries: {} (max {})",
                    self.entries.len(),
                    u16::MAX
                ),
            });
        }
        for entry in &self.entries {
            if !metadata_key_is_canonical(&entry.key) {
                return Err(ServerError::MetadataBlobError {
                    reason: "metadata entry is not canonical".to_string(),
                });
            }
            if entry.key.len() > u16::MAX as usize {
                return Err(ServerError::MetadataBlobError {
                    reason: format!(
                        "metadata key too long: {} bytes (max {})",
                        entry.key.len(),
                        u16::MAX
                    ),
                });
            }
            if entry.value.len() > u16::MAX as usize {
                return Err(ServerError::MetadataBlobError {
                    reason: format!(
                        "metadata value too long: {} bytes (max {})",
                        entry.value.len(),
                        u16::MAX
                    ),
                });
            }
        }

        // Calculate total size
        let mut body_size = 1 + 2; // version + entry_count
        for entry in &self.entries {
            body_size += 2 + entry.key.len() + 2 + entry.value.len();
        }
        let total_size = 4 + body_size; // include the length field itself

        if total_size > u32::MAX as usize {
            return Err(ServerError::MetadataBlobError {
                reason: "metadata blob too large".to_string(),
            });
        }

        let mut buf = Vec::with_capacity(total_size);

        // metadata_len (u32 LE)
        buf.extend_from_slice(&(total_size as u32).to_le_bytes());
        // format_version (u8)
        buf.push(FORMAT_VERSION);
        // entry_count (u16 LE)
        buf.extend_from_slice(&(self.entries.len() as u16).to_le_bytes());

        for entry in &self.entries {
            // key_len (u16 LE)
            buf.extend_from_slice(&(entry.key.len() as u16).to_le_bytes());
            // key bytes
            buf.extend_from_slice(entry.key.as_bytes());
            // val_len (u16 LE)
            buf.extend_from_slice(&(entry.value.len() as u16).to_le_bytes());
            // val bytes
            buf.extend_from_slice(entry.value.as_bytes());
        }

        debug_assert_eq!(buf.len(), total_size);
        Ok(buf)
    }

    /// Read one logical metadata value from a persisted test fixture.
    #[cfg(feature = "test-utils")]
    pub fn stored_value_for_test(data: &[u8], key: &str) -> Result<Option<String>, ServerError> {
        Ok(Self::deserialize(data)?
            .entries
            .into_iter()
            .find(|e| e.key == key)
            .map(|e| e.value))
    }

    /// Deserialize one complete storage-owned nested representation.
    pub(crate) fn deserialize(data: &[u8]) -> Result<MetadataBlob, ServerError> {
        if data.len() < MIN_BLOB_SIZE {
            return Err(ServerError::MetadataBlobError {
                reason: "data too short for metadata blob".to_string(),
            });
        }

        // Read total length
        let total_len = u32::from_le_bytes([data[0], data[1], data[2], data[3]]) as usize;
        if total_len < MIN_BLOB_SIZE || total_len != data.len() {
            return Err(ServerError::MetadataBlobError {
                reason: format!(
                    "invalid metadata blob length: {} (data len: {})",
                    total_len,
                    data.len()
                ),
            });
        }

        let blob_data = &data[..total_len];
        let mut pos = 4;

        // format_version
        let version = blob_data[pos];
        pos += 1;
        if version != FORMAT_VERSION {
            return Err(ServerError::MetadataBlobError {
                reason: format!("unknown metadata blob version: {version}"),
            });
        }

        // entry_count
        let entry_count = u16::from_le_bytes([blob_data[pos], blob_data[pos + 1]]) as usize;
        pos += 2;

        let mut entries = Vec::with_capacity(entry_count);
        for _ in 0..entry_count {
            if pos + 2 > total_len {
                return Err(ServerError::MetadataBlobError {
                    reason: "truncated metadata blob (key_len)".to_string(),
                });
            }
            let key_len = u16::from_le_bytes([blob_data[pos], blob_data[pos + 1]]) as usize;
            pos += 2;

            if pos + key_len > total_len {
                return Err(ServerError::MetadataBlobError {
                    reason: "truncated metadata blob (key)".to_string(),
                });
            }
            let key = std::str::from_utf8(&blob_data[pos..pos + key_len])
                .map_err(|_| ServerError::MetadataBlobError {
                    reason: "invalid UTF-8 in metadata key".to_string(),
                })?
                .to_string();
            pos += key_len;

            if pos + 2 > total_len {
                return Err(ServerError::MetadataBlobError {
                    reason: "truncated metadata blob (val_len)".to_string(),
                });
            }
            let val_len = u16::from_le_bytes([blob_data[pos], blob_data[pos + 1]]) as usize;
            pos += 2;

            if pos + val_len > total_len {
                return Err(ServerError::MetadataBlobError {
                    reason: "truncated metadata blob (value)".to_string(),
                });
            }
            let value = std::str::from_utf8(&blob_data[pos..pos + val_len])
                .map_err(|_| ServerError::MetadataBlobError {
                    reason: "invalid UTF-8 in metadata value".to_string(),
                })?
                .to_string();
            pos += val_len;

            if !metadata_key_is_canonical(&key) {
                return Err(ServerError::MetadataBlobError {
                    reason: "stored metadata entry is not canonical".to_string(),
                });
            }

            entries.push(MetadataEntry { key, value });
        }

        if pos != total_len {
            return Err(ServerError::MetadataBlobError {
                reason: "trailing bytes in metadata blob".to_string(),
            });
        }

        Ok(MetadataBlob { entries })
    }

    #[cfg(test)]
    pub(crate) fn get(&self, key: &str) -> Option<&str> {
        self.entries
            .iter()
            .find(|e| e.key == key)
            .map(|e| e.value.as_str())
    }

    /// Return the number of entries.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Return whether the blob is empty.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Iterate over all entries.
    pub fn iter(&self) -> impl Iterator<Item = &MetadataEntry> {
        self.entries.iter()
    }
}

impl Default for MetadataBlob {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw_single_entry(key: &str, value: &str) -> Vec<u8> {
        let total_len = 7 + 2 + key.len() + 2 + value.len();
        let mut data = Vec::with_capacity(total_len);
        data.extend_from_slice(&u32::try_from(total_len).unwrap().to_le_bytes());
        data.push(FORMAT_VERSION);
        data.extend_from_slice(&1u16.to_le_bytes());
        data.extend_from_slice(&u16::try_from(key.len()).unwrap().to_le_bytes());
        data.extend_from_slice(key.as_bytes());
        data.extend_from_slice(&u16::try_from(value.len()).unwrap().to_le_bytes());
        data.extend_from_slice(value.as_bytes());
        data
    }

    // Frozen v1 fixtures from the original writer, retained for rejection.
    const V1_EMPTY: &[u8] = &[7, 0, 0, 0, 1, 0, 0];
    const V1_ENTRY: &[u8] = &[
        24, 0, 0, 0, 1, 1, 0, 12, 0, b'x', b'-', b'a', b'm', b'z', b'-', b'm', b'e', b't', b'a',
        b'-', b'k', 1, 0, b'v',
    ];
    const V2_EMPTY: &[u8] = &[7, 0, 0, 0, 2, 0, 0];
    const V2_ENTRY: &[u8] = &[
        24, 0, 0, 0, 2, 1, 0, 12, 0, b'x', b'-', b'a', b'm', b'z', b'-', b'm', b'e', b't', b'a',
        b'-', b'k', 1, 0, b'v',
    ];
    const V2_UNICODE: &[u8] = &[
        28, 0, 0, 0, 2, 1, 0, 12, 0, b'x', b'-', b'a', b'm', b'z', b'-', b'm', b'e', b't', b'a',
        b'-', b'k', 5, 0, 0xe2, 0x82, 0xac, b'\t', b'x',
    ];

    const V2_LINE_BREAKS: &[u8] = &[
        28, 0, 0, 0, 2, 1, 0, 12, 0, b'x', b'-', b'a', b'm', b'z', b'-', b'm', b'e', b't', b'a',
        b'-', b'k', 5, 0, 0xc3, 0xa9, b'\r', b'\n', b'b',
    ];

    #[test]
    fn current_user_metadata_matches_frozen_versioned_manifest_and_requires_version_bump() {
        assert_eq!(FORMAT_VERSION, 2);
        for (blob, fixture) in [
            (MetadataBlob::new(), V2_EMPTY),
            (
                MetadataBlob::from_headers(&[("x-amz-meta-k", "v")]).unwrap(),
                V2_ENTRY,
            ),
            (
                MetadataBlob::from_headers(&[("x-amz-meta-k", "=?UTF-8?Q?=E2=82=AC=09x?=")])
                    .unwrap(),
                V2_UNICODE,
            ),
            (
                MetadataBlob::from_headers(&[("x-amz-meta-k", "=?UTF-8?Q?=C3=A9=0D=0Ab?=")])
                    .unwrap(),
                V2_LINE_BREAKS,
            ),
        ] {
            assert_eq!(blob.serialize().unwrap(), fixture);
            assert_eq!(MetadataBlob::deserialize(fixture).unwrap(), blob);
        }

        let mut newer = V2_ENTRY.to_vec();
        newer[4] = 3;
        for fixture in [V1_EMPTY, V1_ENTRY, &newer] {
            let err = MetadataBlob::deserialize(fixture).unwrap_err();
            assert!(matches!(
                err, ServerError::MetadataBlobError { reason }
                    if reason == format!("unknown metadata blob version: {}", fixture[4])
            ));
        }
    }

    #[test]
    fn round_trip_single_entry() {
        let blob = MetadataBlob {
            entries: vec![MetadataEntry {
                key: "x-amz-meta-type".to_string(),
                value: "application/json".to_string(),
            }],
        };
        let data = blob.serialize().unwrap();
        let decoded = MetadataBlob::deserialize(&data).unwrap();
        assert_eq!(decoded, blob);
    }

    #[test]
    fn round_trip_multiple_entries() {
        let blob = MetadataBlob {
            entries: vec![
                MetadataEntry {
                    key: "x-amz-meta-type".to_string(),
                    value: "text/plain".to_string(),
                },
                MetadataEntry {
                    key: "x-amz-meta-author".to_string(),
                    value: "test-user".to_string(),
                },
                MetadataEntry {
                    key: "x-amz-meta-cache".to_string(),
                    value: "max-age=3600".to_string(),
                },
            ],
        };
        let data = blob.serialize().unwrap();
        let decoded = MetadataBlob::deserialize(&data).unwrap();
        assert_eq!(decoded, blob);
    }

    #[test]
    fn deserialize_rejects_trailing_data_inside_or_after_declared_length() {
        let blob = MetadataBlob {
            entries: vec![MetadataEntry {
                key: "x-amz-meta-k".to_string(),
                value: "v".to_string(),
            }],
        };
        let mut data = blob.serialize().unwrap();
        data.push(0);
        assert!(MetadataBlob::deserialize(&data).is_err());

        let declared_len = u32::try_from(data.len()).unwrap().to_le_bytes();
        data[..4].copy_from_slice(&declared_len);
        assert!(MetadataBlob::deserialize(&data).is_err());
    }

    #[test]
    fn construction_and_decode_share_canonical_key_validation() {
        let canonical = MetadataBlob::from_headers(&[("X-Amz-Meta-K", "café")]).unwrap();
        assert_eq!(canonical.get("x-amz-meta-k"), Some("cafÃ©"));
        assert!(MetadataBlob::deserialize(&canonical.serialize().unwrap()).is_ok());

        for (key, value) in [
            ("X-Amz-Meta-K", "value"),
            ("content-type", "value"),
            ("x-amz-meta-bad key", "value"),
        ] {
            assert!(
                MetadataBlob::deserialize(&raw_single_entry(key, value)).is_err(),
                "unexpectedly accepted key={key:?} value={value:?}"
            );
        }

        for (key, value) in [
            ("x-amz-meta-bad key", "value"),
            ("x-amz-meta-k", "bad\nvalue"),
        ] {
            assert!(
                MetadataBlob::from_headers(&[(key, value)]).is_err(),
                "construction unexpectedly accepted key={key:?} value={value:?}"
            );
        }
    }

    #[test]
    fn deserialize_truncated() {
        let blob = MetadataBlob {
            entries: vec![MetadataEntry {
                key: "x-amz-meta-type".to_string(),
                value: "text/plain".to_string(),
            }],
        };
        let data = blob.serialize().unwrap();
        // Truncate
        assert!(MetadataBlob::deserialize(&data[..5]).is_err());
    }

    #[test]
    fn deserialize_bad_version() {
        let mut data = MetadataBlob::new().serialize().unwrap();
        data[4] = 99; // bad version
        assert!(MetadataBlob::deserialize(&data).is_err());
    }

    #[test]
    fn deserialize_bad_length() {
        let mut data = MetadataBlob::new().serialize().unwrap();
        // Set length to something larger than data
        let bad_len = (data.len() as u32 + 100).to_le_bytes();
        data[0..4].copy_from_slice(&bad_len);
        assert!(MetadataBlob::deserialize(&data).is_err());
    }

    #[test]
    fn from_headers_filters_correctly() {
        let headers = [
            ("Content-Type", "text/html"),
            ("Content-Length", "42"),          // not stored
            ("Authorization", "AWS4-HMAC..."), // not stored
            ("X-Amz-Meta-Author", "alice"),
            ("Cache-Control", "no-cache"),
            ("X-Amz-Meta-Version", "1"),
        ];
        let blob = MetadataBlob::from_headers(&headers).unwrap();
        assert_eq!(blob.entries.len(), 2);
        assert_eq!(blob.get("x-amz-meta-author"), Some("alice"));
        assert_eq!(blob.get("x-amz-meta-version"), Some("1"));
    }

    #[test]
    fn get_missing_key() {
        let blob = MetadataBlob::new();
        assert_eq!(blob.get("x-amz-meta-missing"), None);
    }

    #[test]
    fn serialize_rejects_oversized_value() {
        let blob = MetadataBlob {
            entries: vec![MetadataEntry {
                key: "x-amz-meta-k".to_string(),
                value: "x".repeat(u16::MAX as usize + 1),
            }],
        };
        let err = blob.serialize().unwrap_err();
        assert!(matches!(
            err,
            ServerError::MetadataBlobError { reason }
                if reason.starts_with("metadata value too long")
        ));
    }

    #[test]
    fn serialize_rejects_oversized_key() {
        let blob = MetadataBlob {
            entries: vec![MetadataEntry {
                key: format!("x-amz-meta-{}", "k".repeat(u16::MAX as usize + 1)),
                value: "v".to_string(),
            }],
        };
        let err = blob.serialize().unwrap_err();
        assert!(matches!(
            err,
            ServerError::MetadataBlobError { reason }
                if reason.starts_with("metadata key too long")
        ));
    }

    #[test]
    fn serialize_accepts_max_u16_value() {
        let blob = MetadataBlob {
            entries: vec![MetadataEntry {
                key: "x-amz-meta-k".to_string(),
                value: "x".repeat(u16::MAX as usize),
            }],
        };
        let data = blob.serialize().unwrap();
        let decoded = MetadataBlob::deserialize(&data).unwrap();
        assert_eq!(decoded.entries[0].value.len(), u16::MAX as usize);
    }

    #[test]
    fn raw_metadata_octets_are_interpreted_and_measured_once() {
        assert_eq!(user_metadata_value_size_bytes(&vec![0xff; 512]), 1024);
        let metadata =
            MetadataBlob::from_wire_header_iter([("x-amz-meta-raw", b"\xff".as_slice())]).unwrap();
        let entry = metadata.iter().next().unwrap();
        assert_eq!(entry.response_value(MetadataRead::Get), "=?UTF-8?B?w78=?=");
        assert_eq!(entry.response_value(MetadataRead::Head), "=?UTF-8?B?w78=?=");
    }

    #[test]
    fn user_metadata_sizes_precede_word_decoding_and_field_joining() {
        assert_eq!(user_metadata_value_size("é"), 4);
        assert_eq!(user_metadata_value_size("😀"), 8);
        assert_eq!(user_metadata_value_size("=?UTF-8?Q?a_b?="), 15);
        let blob = MetadataBlob::from_headers(&[
            ("x-amz-meta-a", "first"),
            ("x-amz-meta-b", "other"),
            ("X-Amz-Meta-A", ""),
            ("x-amz-meta-a", "=?UTF-8?Q?a_b?="),
        ])
        .unwrap();
        assert_eq!(blob.len(), 2);
        assert_eq!(blob.get("x-amz-meta-a"), Some("first,,a b"));
        assert_eq!(blob.get("x-amz-meta-b"), Some("other"));
    }

    #[test]
    fn encoded_words_are_decoded_once_and_safe_after_storage() {
        for (input, expected) in [
            ("=?UTF-8?Q?hello_world?=", "hello world"),
            ("=?UTF-8?B?aGVsbG8gd29ybGQ=?=", "hello world"),
            (
                "prefix =?UTF-8?Q?one?= =?UTF-8?B?dHdv?= suffix",
                "prefix onetwo suffix",
            ),
            ("=?UTF-8?Q?one?==?utf-8?Q?two?=", "one=?utf-8?Q?two?="),
            ("x=?UTF-8?Q?one_two?=", "x=?UTF-8?Q?one_two?="),
            ("=?UTF-8?Q?=3D=3Futf-8=3FQ=3Ffoo=3F=3D?=", "=?utf-8?Q?foo?="),
            ("=?ISO-8859-1?Q?caf=E9?=", "=?UTF-8?Q?caf=C3=A9?="),
            ("=?windows-1252?Q?=80?=", "=?UTF-8?B?4oKs?="),
            ("=?utf-16?B?/v8AaABp?=", "hi"),
            ("=?utf-16le?B?aABpAA==?=", "hi"),
            ("=?UTF-8?Q?=ED=A0=80?=", "=?UTF-8?B?77+9?="),
            ("=?utf-8?Q?=C3=A9=C3=A9?=", "=?UTF-8?B?w6nDqQ==?="),
            ("=?UTF-8?Q?a=0D=0Ab?=", "a  b"),
            ("=?UTF-8?Q?=C3=A9=0Ab?=", "=?UTF-8?Q?=C3=A9=0Ab?="),
            ("=?UTF-8?Q?=C3=A9=0D=0Ab?=", "=?UTF-8?Q?=C3=A9=0D=0Ab?="),
            ("=?UTF-8?Q?=C3=A9=0A?=", "=?UTF-8?B?w6kK?="),
            ("=?UTF-8?Q?a=0A=00b?=", "=?UTF-8?Q?a=0A=00b?="),
            ("=?UTF-8?Q?a=09b?=", "a\tb"),
            ("=?UTF-8?Q?=00?=", "=?UTF-8?B?AA==?="),
            ("=?utf-8?Q?abc=GG?=", "=?utf-8?Q?abc=GG?="),
            ("=?UTF-8?B?YQ?=", "=?UTF-8?B?YQ?="),
        ] {
            let blob = MetadataBlob::from_headers(&[("x-amz-meta-a", input)]).unwrap();
            let stored = MetadataBlob::deserialize(&blob.serialize().unwrap()).unwrap();
            let value = stored
                .iter()
                .next()
                .unwrap()
                .response_value(MetadataRead::Get);
            assert_eq!(value, expected, "{input}");
            assert!(!value.contains(['\r', '\n', '\0']));
        }
    }

    #[test]
    fn signed_q_escapes_stop_only_at_negative_one() {
        for (input, expected) in [
            ("=?UTF-8?Q??=", ""),
            ("=?UTF-8?Q?a=-1=GG?=", "a"),
            ("=?UTF-8?Q?a=-1b?= =?UTF-8?Q?c?=", "ac"),
            ("=?UTF-8?Q?a=-0b?=", "a\0b"),
            ("=?ISO-8859-1?Q?=-2=-F=FF?=", "þñÿ"),
            ("=?UTF-8?Q?a=+1b?=", "=?UTF-8?Q?a=+1b?="),
            ("=?BAD?Q?=-G?=", "=?BAD?Q?=-G?="),
        ] {
            let blob = MetadataBlob::from_header_iter([("x-amz-meta-k", input)]).unwrap();
            assert_eq!(blob.get("x-amz-meta-k"), Some(expected), "{input}");
        }
        assert!(matches!(
            MetadataBlob::from_header_iter([("x-amz-meta-k", "=?UTF-8?Q?=-1b?=")]),
            Err(UserMetadataError::EmptyDecodedWord)
        ));
        assert!(matches!(
            MetadataBlob::from_header_iter([("x-amz-meta-k", "=?BAD?Q?=-1?=")]),
            Err(UserMetadataError::InvalidEncoding { .. })
        ));
    }

    #[test]
    fn decoded_metadata_preserves_charset_specific_replacement_boundaries() {
        for (input, expected) in [
            ("=?ASCII?Q?A=7F=80=FF?=", "A\u{7f}��"),
            ("=?US-ASCII?Q?A=7F=80=FF?=", "A\u{7f}\u{80}ÿ"),
            ("=?UTF-16?Q?=FE=FF?=", ""),
            ("=?UTF-16?Q?=D8=3D=DE=00?=", "😀"),
            ("=?UTF-16?Q?=FF=FE=3D=D8=00=DE?=", "😀"),
            ("=?UTF-16BE?Q?=D8=00=00=41=00=42?=", "�B"),
            ("=?UTF-16LE?Q?=00=D8=41=00=42=00?=", "�B"),
            ("=?UTF-16?Q?=DC=00=00=41?=", "�A"),
            ("=?UTF-16?Q?=D8=00=D8=00=DC=00?=", "��"),
            ("=?UTF-16?Q?=00=41=FF?=", "A�"),
            ("=?UTF-16?Q?=D8=00=41?=", "�"),
            ("=?UTF-16?Q?=D8=00?=", "�"),
        ] {
            let blob = MetadataBlob::from_header_iter([("x-amz-meta-k", input)]).unwrap();
            assert_eq!(blob.get("x-amz-meta-k"), Some(expected), "{input}");
        }
    }

    #[test]
    fn base64_metadata_decodes_all_groups_before_charset_validation() {
        for (word, expected) in [
            ("YQ==Yg==", "ab"),
            ("YQ==YWI=Yw==", "aabc"),
            ("YQ==!Yg==", "ab"),
            ("YQ==YWJj", "aabc"),
            ("ww==qQ==", "é"),
            ("YQ=A", "a"),
            ("Y===", "c"),
            ("====", "�"),
            ("YQ==Yg", "=?UTF-8?B?YQ==Yg?="),
            ("YQ==Yg=", "=?UTF-8?B?YQ==Yg=?="),
            ("YQ=Yg==", "=?UTF-8?B?YQ=Yg==?="),
            ("", ""),
        ] {
            let value = format!("=?UTF-8?B?{word}?=");
            let blob = MetadataBlob::from_header_iter([("x-amz-meta-k", value.as_str())]).unwrap();
            assert_eq!(blob.get("x-amz-meta-k"), Some(expected), "{word}");
        }
        for word in ["YQ==Yg==", "YQ==YWI=", "YQ=Y", "YQ==Y=AA", "!!!!"] {
            let value = format!("=?BAD?B?{word}?=");
            let error =
                MetadataBlob::from_header_iter([("x-amz-meta-k", value.as_str())]).unwrap_err();
            assert!(
                matches!(error, UserMetadataError::InvalidEncoding { .. }),
                "{word}"
            );
        }
        let value = "=?BAD?B?YQ==Yg?=";
        let blob = MetadataBlob::from_header_iter([("x-amz-meta-k", value)]).unwrap();
        assert_eq!(blob.get("x-amz-meta-k"), Some(value));
    }

    #[test]
    fn joined_field_selects_line_break_representation() {
        let blob = MetadataBlob::from_header_iter([
            ("x-amz-meta-k", "=?UTF-8?Q?a=0Ab?="),
            ("x-amz-meta-k", "=?UTF-8?Q?=C3=A9?="),
        ])
        .unwrap();
        let stored = MetadataBlob::deserialize(&blob.serialize().unwrap()).unwrap();
        assert_eq!(
            stored
                .iter()
                .next()
                .unwrap()
                .response_value(MetadataRead::Get),
            "=?UTF-8?Q?a=0Ab,=C3=A9?="
        );
    }

    #[test]
    fn stored_controls_are_never_literal_response_line_breaks() {
        for (logical, expected) in [
            ("bad\nvalue", "bad value"),
            ("a\r\nX-Fake: yes", "a  X-Fake: yes"),
            ("é\r\nb", "=?UTF-8?Q?=C3=A9=0D=0Ab?="),
            ("bad\x7fvalue", "=?UTF-8?Q?bad=7Fvalue?="),
            ("a\0b", "=?UTF-8?Q?a=00b?="),
        ] {
            let stored =
                MetadataBlob::deserialize(&raw_single_entry("x-amz-meta-k", logical)).unwrap();
            let entry = stored.iter().next().unwrap();
            for read in [MetadataRead::Get, MetadataRead::Head] {
                assert_eq!(entry.response_value(read), expected);
            }
        }
    }

    #[test]
    fn rendering_head_does_not_change_the_stored_supplementary_character() {
        let input = format!(
            "=?UTF-8?Q?{}=F0=9F=98=80{}?=",
            "a".repeat(33),
            "b".repeat(33)
        );
        let metadata = MetadataBlob::from_headers(&[("x-amz-meta-k", &input)]).unwrap();
        let bytes = metadata.serialize().unwrap();
        let stored = MetadataBlob::deserialize(&bytes).unwrap();
        let entry = stored.iter().next().unwrap();
        assert_eq!(
            entry.response_value(MetadataRead::Head),
            format!(
                "=?UTF-8?Q?{}=3F?= =?UTF-8?Q?=3F{}?=",
                "a".repeat(33),
                "b".repeat(33)
            )
        );
        assert_eq!(
            entry.response_value(MetadataRead::Get),
            format!(
                "=?UTF-8?Q?{}?= =?UTF-8?Q?=F0=9F=98=80{}?=",
                "a".repeat(33),
                "b".repeat(33)
            )
        );
        assert_eq!(
            stored.get("x-amz-meta-k").unwrap(),
            format!("{}😀{}", "a".repeat(33), "b".repeat(33))
        );
        assert_eq!(stored.serialize().unwrap(), bytes);
    }

    #[test]
    fn long_metadata_response_splits_on_character_boundaries() {
        let input = format!("=?UTF-8?Q?{}?=", "=C3=A9".repeat(24));
        let blob = MetadataBlob::from_headers(&[("x-amz-meta-a", &input)]).unwrap();
        let value = blob
            .iter()
            .next()
            .unwrap()
            .response_value(MetadataRead::Get);
        assert_eq!(value, "=?UTF-8?B?w6nDqcOpw6nDqcOpw6nDqcOpw6nDqcOp?= =?UTF-8?B?w6nDqcOpw6nDqcOpw6nDqcOpw6nDqcOp?=");
    }

    #[test]
    fn rejected_words_do_not_enter_diagnostics() {
        let err =
            MetadataBlob::from_header_iter([("x-amz-meta-k", "=?BAD?Q?private?=")]).unwrap_err();
        assert!(matches!(err, UserMetadataError::InvalidEncoding { .. }));
        assert!(!format!("{err:?} {err}").contains("private"));
    }

    #[test]
    fn from_headers_rejects_control_chars() {
        let headers = [("X-Amz-Meta-Evil", "value\r\nInjected: header")];
        assert!(MetadataBlob::from_headers(&headers).is_err());

        let headers = [("X-Amz-Meta-Null", "value\x00here")];
        assert!(MetadataBlob::from_headers(&headers).is_err());

        let headers = [("Content-Type", "text/plain\n")];
        assert!(MetadataBlob::from_headers(&headers).is_ok());
    }

    #[test]
    fn from_headers_accepts_non_ascii() {
        // AWS accepts unicode metadata values
        let headers = [("X-Amz-Meta-Name", "caf\u{00e9}")]; // "café"
        assert!(MetadataBlob::from_headers(&headers).is_ok());

        // DEL (0x7F) is a control character and should be rejected
        let headers = [("X-Amz-Meta-Del", "val\x7f")];
        assert!(MetadataBlob::from_headers(&headers).is_err());
    }

    #[test]
    fn from_headers_accepts_clean_values() {
        let headers = [("X-Amz-Meta-Tag", "hello world 123 !@#$%")];
        assert!(MetadataBlob::from_headers(&headers).is_ok());
    }
}
