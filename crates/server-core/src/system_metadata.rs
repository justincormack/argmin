// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use checksum::{ChecksumAlgorithm, ChecksumType};
use s3_types::{
    CacheControl, ContentDisposition, ContentEncoding, ContentLanguage, ContentType, Expires,
    WebsiteRedirectLocation,
};

use crate::error::ServerError;

const FORMAT_VERSION: u8 = 2;

const CONTENT_TYPE_BIT: u16 = 1 << 0;
const CONTENT_ENCODING_BIT: u16 = 1 << 1;
const CACHE_CONTROL_BIT: u16 = 1 << 2;
const CONTENT_DISPOSITION_BIT: u16 = 1 << 3;
const CONTENT_LANGUAGE_BIT: u16 = 1 << 4;
const EXPIRES_BIT: u16 = 1 << 5;
const CHECKSUM_BIT: u16 = 1 << 6;
const WEBSITE_REDIRECT_LOCATION_BIT: u16 = 1 << 7;
const KNOWN_FLAGS: u16 = CONTENT_TYPE_BIT
    | CONTENT_ENCODING_BIT
    | CACHE_CONTROL_BIT
    | CONTENT_DISPOSITION_BIT
    | CONTENT_LANGUAGE_BIT
    | EXPIRES_BIT
    | CHECKSUM_BIT
    | WEBSITE_REDIRECT_LOCATION_BIT;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectChecksumMetadata {
    algorithm: ChecksumAlgorithm,
    checksum_type: Option<ChecksumType>,
    value: String,
}

impl ObjectChecksumMetadata {
    #[must_use]
    pub fn new(
        algorithm: ChecksumAlgorithm,
        checksum_type: Option<ChecksumType>,
        value: String,
    ) -> Self {
        Self {
            algorithm,
            checksum_type,
            value,
        }
    }

    #[must_use]
    pub fn algorithm(&self) -> ChecksumAlgorithm {
        self.algorithm
    }

    #[must_use]
    pub fn checksum_type(&self) -> Option<ChecksumType> {
        self.checksum_type
    }

    #[must_use]
    pub fn value(&self) -> &str {
        &self.value
    }

    #[must_use]
    pub fn header_name(&self) -> &'static str {
        self.algorithm.header_name()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SystemMetadata {
    content_type: Option<ContentType>,
    content_encoding: Option<ContentEncoding>,
    cache_control: Option<CacheControl>,
    content_disposition: Option<ContentDisposition>,
    content_language: Option<ContentLanguage>,
    expires: Option<Expires>,
    checksum: Option<ObjectChecksumMetadata>,
    website_redirect_location: Option<WebsiteRedirectLocation>,
}

fn has_invalid_header_bytes(s: &str) -> bool {
    s.bytes().any(|b| b < 0x20 || b == 0x7f)
}

// Content fields are opaque HTTP octets. Store their Latin-1 view so the
// existing UTF-8 metadata blob can carry every possible field byte unchanged.
fn wire_content_value(value: &[u8]) -> String {
    value.iter().copied().map(char::from).collect()
}

fn checksum_algorithm_from_header_name(name: &str) -> Option<ChecksumAlgorithm> {
    ChecksumAlgorithm::from_header_name(name)
}

pub fn is_checksum_value_header_name(name: &str) -> bool {
    checksum_algorithm_from_header_name(&name.to_ascii_lowercase()).is_some()
}

pub fn is_checksum_algorithm_header_name(name: &str) -> bool {
    name.eq_ignore_ascii_case("x-amz-checksum-algorithm")
}

pub fn is_system_metadata_header_name(name: &str) -> bool {
    is_content_header_name(name)
        || matches!(name, "x-amz-checksum-algorithm" | "x-amz-checksum-type")
        || checksum_algorithm_from_header_name(name).is_some()
}

pub fn is_content_header_name(name: &str) -> bool {
    matches!(
        name,
        "content-type"
            | "content-encoding"
            | "cache-control"
            | "content-disposition"
            | "content-language"
            | "expires"
            | "x-amz-website-redirect-location"
    )
}

#[derive(Debug, thiserror::Error)]
pub enum ContentHeaderError {
    #[error("system metadata value for '{0}' contains invalid header bytes")]
    InvalidValue(String),
    #[error(transparent)]
    Redirect(s3_types::WebsiteRedirectLocationError),
}

impl SystemMetadata {
    pub const EMPTY: Self = Self {
        content_type: None,
        content_encoding: None,
        cache_control: None,
        content_disposition: None,
        content_language: None,
        expires: None,
        checksum: None,
        website_redirect_location: None,
    };

    #[must_use]
    pub const fn new() -> Self {
        Self::EMPTY
    }

    /// Ordinary PUT owns checksums separately until the body has been verified.
    /// This constructor can only populate the content fields.
    ///
    /// A caller must handle the content-specific failure before it can
    /// return a generic server error.
    /// ```compile_fail,E0277
    /// use server_core::{error::ServerError, system_metadata::SystemMetadata};
    /// fn parse(headers: &[(&str, &str)]) -> Result<SystemMetadata, ServerError> {
    ///     Ok(SystemMetadata::from_content_headers(headers.iter().copied())?)
    /// }
    /// ```
    pub fn from_content_headers<'a>(
        headers: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<Self, ContentHeaderError> {
        Self::from_wire_content_headers(
            headers
                .into_iter()
                .map(|(name, value)| (name, value.as_bytes())),
        )
    }

    pub fn from_wire_content_headers<'a>(
        headers: impl IntoIterator<Item = (&'a str, &'a [u8])>,
    ) -> Result<Self, ContentHeaderError> {
        let mut out = Self::new();
        for (name, value) in headers {
            let lower = name.to_ascii_lowercase();
            if is_content_header_name(&lower) {
                out.apply_content_header(&lower, &wire_content_value(value))?;
            }
        }
        Ok(out.finish_content_headers())
    }

    fn finish_content_headers(mut self) -> Self {
        // An empty first field still wins over later Content-Encoding
        // fields. Only discard it once all occurrences have been seen.
        self.content_encoding = self.content_encoding.filter(|v| !v.as_str().is_empty());
        self
    }

    fn apply_content_header(&mut self, lower: &str, value: &str) -> Result<(), ContentHeaderError> {
        match lower {
            "content-type" if self.content_type.is_none() => {
                self.content_type = Some(parse_system_metadata_value(lower, value)?);
            }
            "content-encoding" if self.content_encoding.is_none() => {
                self.content_encoding = Some(parse_system_metadata_value(lower, value)?);
            }
            "cache-control" if self.cache_control.is_none() => {
                self.cache_control = Some(parse_system_metadata_value(lower, value)?);
            }
            "content-disposition" if self.content_disposition.is_none() => {
                self.content_disposition = Some(parse_system_metadata_value(lower, value)?);
            }
            "content-language" if self.content_language.is_none() => {
                self.content_language = Some(parse_system_metadata_value(lower, value)?);
            }
            "expires" if self.expires.is_none() => {
                self.expires = Some(parse_system_metadata_value(lower, value)?);
            }
            "x-amz-website-redirect-location" => {
                self.website_redirect_location = Some(
                    WebsiteRedirectLocation::new(value).map_err(ContentHeaderError::Redirect)?,
                );
            }
            _ => {}
        }
        Ok(())
    }

    pub fn from_headers(headers: &[(&str, &str)]) -> Result<Self, ServerError> {
        Self::from_header_iter(headers.iter().copied())
    }

    pub fn from_header_iter<'a, I>(headers: I) -> Result<Self, ServerError>
    where
        I: IntoIterator<Item = (&'a str, &'a str)>,
    {
        let mut out = Self::new();
        let mut declared_checksum_algorithm = None;
        let mut checksum_type = None;
        let mut checksum_value = None::<(ChecksumAlgorithm, String)>;

        for (name, value) in headers {
            let lower = name.to_ascii_lowercase();
            if has_invalid_header_bytes(value) {
                return Err(ServerError::InvalidRequest {
                    reason: format!(
                        "system metadata value for '{lower}' contains invalid header bytes"
                    ),
                });
            }
            match lower.as_str() {
                "x-amz-checksum-algorithm" => {
                    declared_checksum_algorithm = Some(
                        ChecksumAlgorithm::parse(value)
                            .ok_or_else(ServerError::unsupported_checksum_algorithm)?,
                    );
                }
                "x-amz-checksum-type" => {
                    checksum_type = Some(ChecksumType::parse(value).ok_or_else(|| {
                        ServerError::InvalidRequest {
                            reason: format!("invalid checksum type: {value}"),
                        }
                    })?);
                }
                _ if lower.starts_with("x-amz-checksum-") => {
                    if let Some(algo) = checksum_algorithm_from_header_name(&lower) {
                        if let Some((existing_algo, _)) = &checksum_value {
                            if *existing_algo != algo {
                                return Err(ServerError::InvalidRequest {
                                    reason: format!(
                                        "conflicting checksum headers: {} and {}",
                                        existing_algo.header_name(),
                                        algo.header_name()
                                    ),
                                });
                            }
                            return Err(ServerError::DuplicateChecksumHeader {
                                header: algo.header_name().to_string(),
                                value: value.to_string(),
                            });
                        } else {
                            checksum_value = Some((algo, value.to_string()));
                        }
                    }
                }
                _ if is_content_header_name(&lower) => out
                    .apply_content_header(&lower, &wire_content_value(value.as_bytes()))
                    .map_err(|error| ServerError::InvalidRequest {
                        reason: error.to_string(),
                    })?,
                _ => {}
            }
        }

        if let (Some(declared), Some((actual, _))) = (declared_checksum_algorithm, &checksum_value)
        {
            if declared != *actual {
                return Err(ServerError::InvalidRequest {
                    reason: format!(
                        "checksum algorithm {} does not match checksum header {}",
                        declared.as_str(),
                        actual.header_name()
                    ),
                });
            }
        }

        if let Some((algorithm, value)) = checksum_value {
            out.checksum = Some(ObjectChecksumMetadata::new(algorithm, checksum_type, value));
        }

        Ok(out.finish_content_headers())
    }

    #[must_use]
    pub fn content_type(&self) -> Option<&ContentType> {
        self.content_type.as_ref()
    }

    #[must_use]
    pub fn content_encoding(&self) -> Option<&ContentEncoding> {
        self.content_encoding.as_ref()
    }

    #[must_use]
    pub fn cache_control(&self) -> Option<&CacheControl> {
        self.cache_control.as_ref()
    }

    #[must_use]
    pub fn content_disposition(&self) -> Option<&ContentDisposition> {
        self.content_disposition.as_ref()
    }

    #[must_use]
    pub fn content_language(&self) -> Option<&ContentLanguage> {
        self.content_language.as_ref()
    }

    #[must_use]
    pub fn expires(&self) -> Option<&Expires> {
        self.expires.as_ref()
    }

    #[must_use]
    pub fn website_redirect_location(&self) -> Option<&WebsiteRedirectLocation> {
        self.website_redirect_location.as_ref()
    }

    pub fn set_website_redirect_location(&mut self, value: WebsiteRedirectLocation) {
        self.website_redirect_location = Some(value);
    }

    pub fn clear_website_redirect_location(&mut self) {
        self.website_redirect_location = None;
    }

    #[must_use]
    pub fn checksum(&self) -> Option<&ObjectChecksumMetadata> {
        self.checksum.as_ref()
    }

    pub fn set_checksum(
        &mut self,
        algorithm: ChecksumAlgorithm,
        checksum_type: Option<ChecksumType>,
        value: impl Into<String>,
    ) {
        self.checksum = Some(ObjectChecksumMetadata::new(
            algorithm,
            checksum_type,
            value.into(),
        ));
    }

    pub fn clear_checksum(&mut self) {
        self.checksum = None;
    }

    #[must_use]
    pub fn take_checksum(&mut self) -> Option<ObjectChecksumMetadata> {
        self.checksum.take()
    }

    pub fn strip_checksum_values(&mut self) {
        self.checksum = None;
    }

    pub fn strip_aws_chunked_content_encoding(
        &mut self,
    ) -> Result<(), s3_types::ContentEncodingError> {
        let Some(encoding) = self.content_encoding.as_ref() else {
            return Ok(());
        };
        let original = encoding.as_str();
        let parts: Vec<&str> = original.split(',').collect();
        let filtered: Vec<&str> = parts
            .iter()
            .copied()
            .filter(|part| !part.trim().eq_ignore_ascii_case("aws-chunked"))
            .collect();
        if filtered.len() == parts.len() {
            return Ok(());
        }
        if filtered.is_empty() {
            self.content_encoding = None;
        } else {
            let mut normalized = String::new();
            for (index, part) in filtered.iter().enumerate() {
                if index != 0 {
                    normalized.push(',');
                }
                if index == 0 {
                    normalized.push_str(part.trim_start_matches(' '));
                } else {
                    normalized.push_str(part);
                }
            }
            let normalized = normalized.trim_end_matches(' ').to_owned();
            self.content_encoding = Some(ContentEncoding::new(normalized)?);
        }
        Ok(())
    }

    pub fn merge_from(&mut self, other: &Self) {
        if other.content_type.is_some() {
            self.content_type = other.content_type.clone();
        }
        if other.content_encoding.is_some() {
            self.content_encoding = other.content_encoding.clone();
        }
        if other.cache_control.is_some() {
            self.cache_control = other.cache_control.clone();
        }
        if other.content_disposition.is_some() {
            self.content_disposition = other.content_disposition.clone();
        }
        if other.content_language.is_some() {
            self.content_language = other.content_language.clone();
        }
        if other.expires.is_some() {
            self.expires = other.expires.clone();
        }
        if other.website_redirect_location.is_some() {
            self.website_redirect_location = other.website_redirect_location.clone();
        }
        if other.checksum.is_some() {
            self.checksum = other.checksum.clone();
        }
    }

    #[must_use]
    pub fn checksum_algorithm(&self) -> Option<ChecksumAlgorithm> {
        self.checksum
            .as_ref()
            .map(ObjectChecksumMetadata::algorithm)
    }

    #[must_use]
    pub fn checksum_type(&self) -> Option<ChecksumType> {
        self.checksum
            .as_ref()
            .and_then(ObjectChecksumMetadata::checksum_type)
    }

    #[must_use]
    pub fn checksum_header_value(&self) -> Option<(&'static str, &str)> {
        self.checksum
            .as_ref()
            .map(|checksum| (checksum.header_name(), checksum.value()))
    }

    #[must_use]
    pub fn checksum_header_pairs(&self) -> Vec<(&'static str, &str)> {
        let mut headers = Vec::new();
        if let Some((name, value)) = self.checksum_header_value() {
            headers.push((name, value));
        }
        if let Some(checksum_type) = self.checksum_type() {
            headers.push(("x-amz-checksum-type", checksum_type.as_str()));
        }
        headers
    }

    pub(crate) fn serialize(&self) -> Result<Vec<u8>, ServerError> {
        let mut out = Vec::new();
        out.push(FORMAT_VERSION);
        let mut flags = 0u16;
        if self.content_type.is_some() {
            flags |= CONTENT_TYPE_BIT;
        }
        if self.content_encoding.is_some() {
            flags |= CONTENT_ENCODING_BIT;
        }
        if self.cache_control.is_some() {
            flags |= CACHE_CONTROL_BIT;
        }
        if self.content_disposition.is_some() {
            flags |= CONTENT_DISPOSITION_BIT;
        }
        if self.content_language.is_some() {
            flags |= CONTENT_LANGUAGE_BIT;
        }
        if self.expires.is_some() {
            flags |= EXPIRES_BIT;
        }
        if self.checksum.is_some() {
            flags |= CHECKSUM_BIT;
        }
        if self.website_redirect_location.is_some() {
            flags |= WEBSITE_REDIRECT_LOCATION_BIT;
        }
        out.extend_from_slice(&flags.to_le_bytes());

        for value in [
            self.content_type.as_ref().map(ContentType::as_str),
            self.content_encoding.as_ref().map(ContentEncoding::as_str),
            self.cache_control.as_ref().map(CacheControl::as_str),
            self.content_disposition
                .as_ref()
                .map(ContentDisposition::as_str),
            self.content_language.as_ref().map(ContentLanguage::as_str),
            self.expires.as_ref().map(Expires::as_str),
            self.website_redirect_location
                .as_ref()
                .map(WebsiteRedirectLocation::as_str),
        ]
        .into_iter()
        .flatten()
        {
            if value.chars().any(|character| u32::from(character) > 0xff) {
                return Err(ServerError::MetadataBlobError {
                    reason: "non-Latin-1 system metadata content field".to_string(),
                });
            }
            let len = u16::try_from(value.len()).map_err(|_| ServerError::MetadataBlobError {
                reason: "system metadata value too long".to_string(),
            })?;
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(value.as_bytes());
        }

        if let Some(checksum) = &self.checksum {
            out.push(checksum.algorithm.wire_tag());
            out.push(ChecksumType::optional_wire_tag(checksum.checksum_type));
            let len = u16::try_from(checksum.value.len()).map_err(|_| {
                ServerError::MetadataBlobError {
                    reason: "checksum metadata value too long".to_string(),
                }
            })?;
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(checksum.value.as_bytes());
        }

        Ok(out)
    }

    pub(crate) fn deserialize(data: &[u8]) -> Result<Self, ServerError> {
        if data.len() < 3 {
            return Err(ServerError::MetadataBlobError {
                reason: "system metadata blob too short".to_string(),
            });
        }
        if data[0] != FORMAT_VERSION {
            return Err(ServerError::MetadataBlobError {
                reason: format!("unknown system metadata blob version: {}", data[0]),
            });
        }
        let flags = u16::from_le_bytes([data[1], data[2]]);
        if flags & !KNOWN_FLAGS != 0 {
            return Err(ServerError::MetadataBlobError {
                reason: format!(
                    "unknown system metadata flags: {:#06x}",
                    flags & !KNOWN_FLAGS
                ),
            });
        }
        let mut pos = 3usize;
        fn read_system_string(
            data: &[u8],
            pos: &mut usize,
            field: &str,
        ) -> Result<String, ServerError> {
            if *pos + 2 > data.len() {
                return Err(ServerError::MetadataBlobError {
                    reason: format!("truncated system metadata ({field} length)"),
                });
            }
            let len = u16::from_le_bytes([data[*pos], data[*pos + 1]]) as usize;
            *pos += 2;
            if *pos + len > data.len() {
                return Err(ServerError::MetadataBlobError {
                    reason: format!("truncated system metadata ({field} value)"),
                });
            }
            let value = std::str::from_utf8(&data[*pos..*pos + len])
                .map_err(|_| ServerError::MetadataBlobError {
                    reason: format!("invalid UTF-8 in system metadata {field}"),
                })?
                .to_string();
            *pos += len;
            Ok(value)
        }

        fn read_content_string(
            data: &[u8],
            pos: &mut usize,
            field: &str,
        ) -> Result<String, ServerError> {
            let value = read_system_string(data, pos, field)?;
            if value.chars().any(|character| u32::from(character) > 0xff) {
                return Err(ServerError::MetadataBlobError {
                    reason: format!("non-Latin-1 system metadata {field}"),
                });
            }
            Ok(value)
        }

        let content_type = if flags & CONTENT_TYPE_BIT != 0 {
            Some(
                ContentType::new(read_content_string(data, &mut pos, "content-type")?).map_err(
                    |err| ServerError::MetadataBlobError {
                        reason: format!("invalid content-type metadata: {err}"),
                    },
                )?,
            )
        } else {
            None
        };
        let content_encoding = if flags & CONTENT_ENCODING_BIT != 0 {
            Some(
                ContentEncoding::new(read_content_string(data, &mut pos, "content-encoding")?)
                    .map_err(|err| ServerError::MetadataBlobError {
                        reason: format!("invalid content-encoding metadata: {err}"),
                    })?,
            )
        } else {
            None
        };
        let cache_control = if flags & CACHE_CONTROL_BIT != 0 {
            Some(
                CacheControl::new(read_content_string(data, &mut pos, "cache-control")?).map_err(
                    |err| ServerError::MetadataBlobError {
                        reason: format!("invalid cache-control metadata: {err}"),
                    },
                )?,
            )
        } else {
            None
        };
        let content_disposition = if flags & CONTENT_DISPOSITION_BIT != 0 {
            Some(
                ContentDisposition::new(read_content_string(
                    data,
                    &mut pos,
                    "content-disposition",
                )?)
                .map_err(|err| ServerError::MetadataBlobError {
                    reason: format!("invalid content-disposition metadata: {err}"),
                })?,
            )
        } else {
            None
        };
        let content_language = if flags & CONTENT_LANGUAGE_BIT != 0 {
            Some(
                ContentLanguage::new(read_content_string(data, &mut pos, "content-language")?)
                    .map_err(|err| ServerError::MetadataBlobError {
                        reason: format!("invalid content-language metadata: {err}"),
                    })?,
            )
        } else {
            None
        };
        let expires = if flags & EXPIRES_BIT != 0 {
            Some(
                Expires::new(read_content_string(data, &mut pos, "expires")?).map_err(|err| {
                    ServerError::MetadataBlobError {
                        reason: format!("invalid expires metadata: {err}"),
                    }
                })?,
            )
        } else {
            None
        };
        let website_redirect_location = if flags & WEBSITE_REDIRECT_LOCATION_BIT != 0 {
            Some(
                WebsiteRedirectLocation::new(read_content_string(
                    data,
                    &mut pos,
                    "x-amz-website-redirect-location",
                )?)
                .map_err(|err| ServerError::MetadataBlobError {
                    reason: format!("invalid website redirect location: {err}"),
                })?,
            )
        } else {
            None
        };
        let checksum = if flags & CHECKSUM_BIT != 0 {
            if pos + 4 > data.len() {
                return Err(ServerError::MetadataBlobError {
                    reason: "truncated system metadata checksum".to_string(),
                });
            }
            let algorithm = ChecksumAlgorithm::from_wire_tag(data[pos]).ok_or_else(|| {
                ServerError::MetadataBlobError {
                    reason: format!("invalid checksum algorithm {}", data[pos]),
                }
            })?;
            pos += 1;
            let checksum_type_wire_tag = data[pos];
            pos += 1;
            let checksum_type = ChecksumType::from_optional_wire_tag(checksum_type_wire_tag)
                .ok_or_else(|| ServerError::MetadataBlobError {
                    reason: format!("invalid checksum type {checksum_type_wire_tag}"),
                })?;
            let value = read_system_string(data, &mut pos, "checksum")?;
            Some(ObjectChecksumMetadata::new(algorithm, checksum_type, value))
        } else {
            None
        };

        if pos != data.len() {
            return Err(ServerError::MetadataBlobError {
                reason: "trailing bytes in system metadata blob".to_string(),
            });
        }

        Ok(Self {
            content_type,
            content_encoding,
            cache_control,
            content_disposition,
            content_language,
            expires,
            checksum,
            website_redirect_location,
        })
    }
}

fn parse_system_metadata_value<T: TryFrom<String>>(
    header_name: &str,
    value: &str,
) -> Result<T, ContentHeaderError> {
    T::try_from(value.to_string())
        .map_err(|_| ContentHeaderError::InvalidValue(header_name.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_content_type_octets_survive_storage_round_trip() {
        let metadata = SystemMetadata::from_wire_content_headers([
            ("content-type", b"\xff".as_slice()),
            ("cache-control", b"caf\xc3\xa9".as_slice()),
        ])
        .unwrap();
        let stored = SystemMetadata::deserialize(&metadata.serialize().unwrap()).unwrap();
        assert_eq!(stored.content_type().unwrap().as_str(), "ÿ");
        assert_eq!(stored.cache_control().unwrap().as_str(), "cafÃ©");
        // V1 used the same payload bytes for logical UTF-8 "é"; the version
        // boundary prevents the V2 reader from interpreting them as raw 0xe9.
        const V1_UTF8_E_ACUTE: &[u8] = &[1, CONTENT_TYPE_BIT as u8, 0, 2, 0, 0xc3, 0xa9];
        let raw_e9 =
            SystemMetadata::from_wire_content_headers([("content-type", b"\xe9".as_slice())])
                .unwrap();
        assert_eq!(
            raw_e9.serialize().unwrap(),
            [2, CONTENT_TYPE_BIT as u8, 0, 2, 0, 0xc3, 0xa9]
        );
        assert!(SystemMetadata::deserialize(V1_UTF8_E_ACUTE).is_err());
    }

    #[test]
    fn v2_rejects_non_latin1_content_fields() {
        for (field, flag) in [
            ("content-type", CONTENT_TYPE_BIT),
            ("content-encoding", CONTENT_ENCODING_BIT),
            ("cache-control", CACHE_CONTROL_BIT),
            ("content-disposition", CONTENT_DISPOSITION_BIT),
            ("content-language", CONTENT_LANGUAGE_BIT),
            ("expires", EXPIRES_BIT),
            (
                "x-amz-website-redirect-location",
                WEBSITE_REDIRECT_LOCATION_BIT,
            ),
        ] {
            let mut encoded = vec![FORMAT_VERSION];
            encoded.extend_from_slice(&flag.to_le_bytes());
            encoded.extend_from_slice(&3_u16.to_le_bytes());
            encoded.extend_from_slice("€".as_bytes());
            assert!(
                matches!(
                    SystemMetadata::deserialize(&encoded),
                    Err(ServerError::MetadataBlobError { reason })
                        if reason == format!("non-Latin-1 system metadata {field}")
                ),
                "{field}"
            );
        }
        let mut metadata = SystemMetadata::new();
        metadata.content_type = Some(ContentType::new("€").unwrap());
        assert!(matches!(
            metadata.serialize(),
            Err(ServerError::MetadataBlobError { .. })
        ));
    }

    #[test]
    fn content_headers_exclude_unverified_checksums() {
        let metadata = SystemMetadata::from_content_headers([
            ("Content-Type", "text/plain"),
            ("X-Amz-Checksum-Type", "BOGUS"),
            ("X-Amz-Checksum-Crc32", "AAAAAA=="),
        ])
        .unwrap();
        assert_eq!(metadata.content_type().unwrap().as_str(), "text/plain");
        assert!(metadata.checksum().is_none());
    }

    #[test]
    fn content_headers_preserve_redirect_rejection() {
        let err = SystemMetadata::from_content_headers([("X-Amz-Website-Redirect-Location", "")])
            .unwrap_err();
        assert!(matches!(
            err,
            ContentHeaderError::Redirect(s3_types::WebsiteRedirectLocationError::Empty)
        ));
    }

    #[test]
    fn from_headers_extracts_only_system_headers() {
        let metadata = SystemMetadata::from_headers(&[
            ("Content-Type", "text/plain"),
            ("X-Amz-Meta-Author", "alice"),
            ("Cache-Control", "no-cache"),
            ("X-Amz-Website-Redirect-Location", "/landing/index.html"),
            ("X-Amz-Checksum-Sha256", "abc"),
            ("X-Amz-Checksum-Type", "FULL_OBJECT"),
        ])
        .unwrap();
        assert_eq!(
            metadata.content_type().map(ContentType::as_str),
            Some("text/plain")
        );
        assert_eq!(
            metadata.cache_control().map(CacheControl::as_str),
            Some("no-cache")
        );
        assert_eq!(
            metadata
                .website_redirect_location()
                .map(WebsiteRedirectLocation::as_str),
            Some("/landing/index.html")
        );
        let checksum = metadata.checksum().unwrap();
        assert_eq!(checksum.algorithm(), ChecksumAlgorithm::Sha256);
        assert_eq!(checksum.checksum_type(), Some(ChecksumType::FullObject));
        assert_eq!(checksum.value(), "abc");
    }

    #[test]
    fn from_headers_rejects_invalid_checksum_algorithm() {
        let err = SystemMetadata::from_headers(&[
            ("X-Amz-Checksum-Algorithm", "BOGUS"),
            ("X-Amz-Checksum-Sha256", "abc"),
        ])
        .unwrap_err();
        match err {
            ServerError::InvalidRequestHostId { reason } => {
                assert_eq!(reason, ServerError::UNSUPPORTED_CHECKSUM_ALGORITHM_MESSAGE)
            }
            other => panic!("expected InvalidRequestHostId, got {other:?}"),
        }
    }

    #[test]
    fn from_headers_rejects_checksum_algorithm_value_mismatch() {
        let err = SystemMetadata::from_headers(&[
            ("X-Amz-Checksum-Crc32", "abc"),
            ("X-Amz-Checksum-Algorithm", "SHA256"),
        ])
        .unwrap_err();
        assert!(matches!(err, ServerError::InvalidRequest { .. }));
    }

    #[test]
    fn from_headers_rejects_invalid_checksum_type() {
        let err = SystemMetadata::from_headers(&[
            ("X-Amz-Checksum-Sha256", "abc"),
            ("X-Amz-Checksum-Type", "NOT_A_TYPE"),
        ])
        .unwrap_err();
        assert!(matches!(err, ServerError::InvalidRequest { .. }));
    }

    #[test]
    fn from_headers_rejects_conflicting_checksum_value_headers() {
        let err = SystemMetadata::from_headers(&[
            ("X-Amz-Checksum-Crc32", "abc"),
            ("X-Amz-Checksum-Sha256", "def"),
        ])
        .unwrap_err();
        assert!(matches!(err, ServerError::InvalidRequest { .. }));
    }

    #[test]
    fn from_headers_rejects_conflicting_checksum_value_headers_in_mirror_order() {
        let err = SystemMetadata::from_headers(&[
            ("X-Amz-Checksum-Sha256", "def"),
            ("X-Amz-Checksum-Crc32", "abc"),
        ])
        .unwrap_err();
        assert!(matches!(err, ServerError::InvalidRequest { .. }));
    }

    #[test]
    fn from_headers_rejects_duplicate_same_checksum_header() {
        for (first, second) in [("abc", "def"), ("def", "abc")] {
            let err = SystemMetadata::from_headers(&[
                ("X-Amz-Checksum-Crc32", first),
                ("X-Amz-Checksum-Crc32", second),
            ])
            .unwrap_err();
            match err {
                ServerError::DuplicateChecksumHeader { header, value } => {
                    assert_eq!(header, "x-amz-checksum-crc32");
                    assert_eq!(value, second);
                }
                other => panic!("expected DuplicateChecksumHeader, got {other:?}"),
            }
        }
    }

    #[test]
    fn from_headers_checksum_algorithm_value_match_is_order_independent() {
        for headers in [
            [
                ("X-Amz-Checksum-Algorithm", "SHA256"),
                ("X-Amz-Checksum-Sha256", "abc"),
            ],
            [
                ("X-Amz-Checksum-Sha256", "abc"),
                ("X-Amz-Checksum-Algorithm", "SHA256"),
            ],
        ] {
            let metadata = SystemMetadata::from_headers(&headers).unwrap();
            let checksum = metadata.checksum().unwrap();
            assert_eq!(checksum.algorithm(), ChecksumAlgorithm::Sha256);
            assert_eq!(checksum.value(), "abc");
        }
    }

    #[test]
    fn encoding_matches_golden_baseline() {
        let empty = SystemMetadata::new();
        assert_eq!(empty.serialize().unwrap(), [2, 0, 0]);
        assert_eq!(SystemMetadata::deserialize(&[2, 0, 0]).unwrap(), empty);
        assert!(SystemMetadata::deserialize(&[1, 0, 0]).is_err());

        let mut metadata = SystemMetadata {
            content_type: Some(ContentType::new("a").unwrap()),
            content_encoding: Some(ContentEncoding::new("b").unwrap()),
            cache_control: Some(CacheControl::new("c").unwrap()),
            content_disposition: Some(ContentDisposition::new("d").unwrap()),
            content_language: Some(ContentLanguage::new("e").unwrap()),
            expires: Some(Expires::new("f").unwrap()),
            checksum: None,
            website_redirect_location: Some(WebsiteRedirectLocation::new("/g").unwrap()),
        };
        metadata.set_checksum(
            ChecksumAlgorithm::Crc32,
            Some(ChecksumType::FullObject),
            "h",
        );
        let previous_v1 = [
            1, 0xff, 0, 1, 0, b'a', 1, 0, b'b', 1, 0, b'c', 1, 0, b'd', 1, 0, b'e', 1, 0, b'f', 2,
            0, b'/', b'g', 0, 1, 1, 0, b'h',
        ];
        let expected = [
            2, 0xff, 0, 1, 0, b'a', 1, 0, b'b', 1, 0, b'c', 1, 0, b'd', 1, 0, b'e', 1, 0, b'f', 2,
            0, b'/', b'g', 0, 1, 1, 0, b'h',
        ];
        assert_eq!(metadata.serialize().unwrap(), expected);
        assert_eq!(SystemMetadata::deserialize(&expected).unwrap(), metadata);
        assert!(SystemMetadata::deserialize(&previous_v1).is_err());
    }

    #[test]
    fn checksum_discriminants_match_complete_golden_baseline() {
        let algorithms = [
            (ChecksumAlgorithm::Crc32, 0),
            (ChecksumAlgorithm::Crc32c, 1),
            (ChecksumAlgorithm::Sha1, 2),
            (ChecksumAlgorithm::Sha256, 3),
            (ChecksumAlgorithm::Crc64nvme, 4),
            (ChecksumAlgorithm::Md5, 5),
            (ChecksumAlgorithm::XxHash64, 6),
            (ChecksumAlgorithm::XxHash3, 7),
            (ChecksumAlgorithm::XxHash128, 8),
            (ChecksumAlgorithm::Sha512, 9),
        ];
        assert_eq!(
            algorithms.map(|(algorithm, _)| algorithm),
            ChecksumAlgorithm::ALL
        );
        for (algorithm, tag) in algorithms {
            let mut metadata = SystemMetadata::new();
            metadata.set_checksum(algorithm, None, "v");
            let expected = [2, CHECKSUM_BIT as u8, 0, tag, u8::MAX, 1, 0, b'v'];
            assert_eq!(metadata.serialize().unwrap(), expected);
            let decoded = SystemMetadata::deserialize(&expected).unwrap();
            let checksum = decoded.checksum().unwrap();
            assert_eq!(checksum.algorithm(), algorithm);
            assert_eq!(checksum.checksum_type(), None);
        }

        for (checksum_type, tag) in [
            (None, u8::MAX),
            (Some(ChecksumType::Composite), 0),
            (Some(ChecksumType::FullObject), 1),
        ] {
            let mut metadata = SystemMetadata::new();
            metadata.set_checksum(ChecksumAlgorithm::Crc32, checksum_type, "v");
            let expected = [2, CHECKSUM_BIT as u8, 0, 0, tag, 1, 0, b'v'];
            assert_eq!(metadata.serialize().unwrap(), expected);
            let decoded = SystemMetadata::deserialize(&expected).unwrap();
            assert_eq!(decoded.checksum().unwrap().checksum_type(), checksum_type);
        }
    }

    #[test]
    fn deserialize_rejects_non_current_or_incomplete_representations() {
        for version in [0, 1, FORMAT_VERSION + 1] {
            let error = SystemMetadata::deserialize(&[version, 0, 0]).unwrap_err();
            assert!(matches!(
                error,
                ServerError::MetadataBlobError { reason }
                    if reason == format!("unknown system metadata blob version: {version}")
            ));
        }
        for malformed in [
            &[][..],
            &[2][..],
            &[2, 0][..],
            &[2, 0, 1][..],
            &[2, 0, 0, 0][..],
            &[2, CHECKSUM_BIT as u8, 0, 10, u8::MAX, 0, 0][..],
            &[2, CHECKSUM_BIT as u8, 0, 0, 2, 0, 0][..],
        ] {
            assert!(
                SystemMetadata::deserialize(malformed).is_err(),
                "unexpectedly accepted {malformed:?}"
            );
        }
    }

    #[test]
    fn content_encoding_uses_first_field_even_when_empty() {
        for (values, expected) in [
            (vec![""], None),
            (vec!["", "gzip"], None),
            (vec!["gzip", ""], Some("gzip")),
        ] {
            let headers = values.into_iter().map(|v| ("Content-Encoding", v));
            for metadata in [
                SystemMetadata::from_content_headers(headers.clone()).unwrap(),
                SystemMetadata::from_header_iter(headers).unwrap(),
            ] {
                let stored = SystemMetadata::deserialize(&metadata.serialize().unwrap()).unwrap();
                assert_eq!(
                    stored.content_encoding().map(ContentEncoding::as_str),
                    expected
                );
            }
        }
    }

    #[test]
    fn strip_aws_chunked_content_encoding_removes_transport_token() {
        let mut metadata =
            SystemMetadata::from_headers(&[("Content-Encoding", "gzip, aws-chunked")]).unwrap();
        metadata.strip_aws_chunked_content_encoding().unwrap();
        assert_eq!(
            metadata.content_encoding().map(ContentEncoding::as_str),
            Some("gzip")
        );
    }

    #[test]
    fn strip_aws_chunked_content_encoding_preserves_remaining_spacing() {
        let mut metadata =
            SystemMetadata::from_headers(&[("Content-Encoding", "gzip, aws-chunked, br")]).unwrap();
        metadata.strip_aws_chunked_content_encoding().unwrap();
        assert_eq!(
            metadata.content_encoding().map(ContentEncoding::as_str),
            Some("gzip, br")
        );
    }

    #[test]
    fn strip_aws_chunked_content_encoding_does_not_expand_without_spaces() {
        let mut metadata =
            SystemMetadata::from_headers(&[("Content-Encoding", "gzip,aws-chunked,br")]).unwrap();
        metadata.strip_aws_chunked_content_encoding().unwrap();
        assert_eq!(
            metadata.content_encoding().map(ContentEncoding::as_str),
            Some("gzip,br")
        );
    }

    #[test]
    fn strip_aws_chunked_content_encoding_handles_leading_token_without_panic() {
        let long_token = "x".repeat(2030);
        let header_value = format!("aws-chunked,{long_token}");
        let mut metadata =
            SystemMetadata::from_headers(&[("Content-Encoding", header_value.as_str())]).unwrap();
        metadata.strip_aws_chunked_content_encoding().unwrap();
        assert_eq!(
            metadata.content_encoding().map(ContentEncoding::as_str),
            Some(long_token.as_str())
        );
    }

    #[test]
    fn round_trip_website_redirect_without_checksum() {
        let mut metadata = SystemMetadata::new();
        metadata.set_website_redirect_location(
            WebsiteRedirectLocation::new("https://example.com/docs").unwrap(),
        );

        let bytes = metadata.serialize().unwrap();
        let decoded = SystemMetadata::deserialize(&bytes).unwrap();

        assert_eq!(
            decoded
                .website_redirect_location()
                .map(WebsiteRedirectLocation::as_str),
            Some("https://example.com/docs")
        );
        assert_eq!(decoded, metadata);
    }
}
