// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! PUT metadata validation spans several precedence points. Keep the same
//! selected request through size checks, duplicate checks and construction.

use super::*;
use server_core::metadata_blob::UserMetadataError;
use server_core::system_metadata::{is_content_header_name, ContentHeaderError};

pub(super) struct Headers<'a> {
    route: &'a PutRoute<'a>,
}

pub(super) struct Validated<'a> {
    pub(super) condition: &'a WriteCondition,
    pub(super) metadata: MetadataBlob,
    pub(super) system_metadata: SystemMetadata,
    pub(super) checksums: Checksums,
}

impl<'a> Headers<'a> {
    pub(super) fn measure(route: &'a PutRoute<'a>) -> Result<Self, Failure> {
        let (put, request, ..) = route.parts();
        validate_write_request_header_section_size(request)
            .map_err(|size| Error::Size(size).reject(put))?;
        validate_metadata_size(
            request
                .raw_headers()
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_bytes())),
            is_content_header_name,
        )
        .map_err(|size| Error::Size(size).reject(put))?;
        Ok(Self { route })
    }

    pub(super) fn validate(self) -> Result<Validated<'a>, Failure> {
        use PutValidationError as E;
        let (put, req, ..) = self.route.parts();
        let reject = |error: Error| error.reject(put);
        // Duplicate conditions precede duplicate redirects. A single
        // unsupported condition follows both duplicate checks.
        if let Err(error @ (E::DuplicateIfMatch | E::DuplicateIfNoneMatch)) = put.condition {
            return Err(put.reject(error));
        }
        if let Some(value) =
            first_duplicate_header_value(req, WEBSITE_REDIRECT_LOCATION_HEADER_NAME)
        {
            return Err(reject(Error::DuplicateRedirect(value.to_owned())));
        }
        let condition = put.condition.as_ref().map_err(|e| put.reject(*e))?;

        // The trailer declaration precedes metadata values, while inline
        // checksum and Content-MD5 failures follow them.
        let declaration = Checksums::declaration(self.route)?;
        let metadata = MetadataBlob::from_wire_header_iter(
            req.raw_headers()
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_bytes())),
        )
        .map_err(|error| reject(Error::User(error)))?;
        let mut system_metadata = SystemMetadata::from_wire_content_headers(
            req.raw_headers()
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_bytes())),
        )
        .map_err(|error| reject(Error::Content(error)))?;
        check_storage_class(req).map_err(reject)?;
        if matches!(self.route, PutRoute::Streaming { chunked: true, .. }) {
            system_metadata
                .strip_aws_chunked_content_encoding()
                .map_err(|error| reject(Error::Encoding(error)))?;
        }
        let checksums = declaration.finish()?;
        Ok(Validated {
            condition,
            metadata,
            system_metadata,
            checksums,
        })
    }
}

fn check_storage_class(req: &S3Request) -> Result<(), Error> {
    let mut values = req.header_values("x-amz-storage-class");
    let Some(value) = values.next() else {
        return Ok(());
    };
    if let Some(second) = values.next() {
        return Err(Error::DuplicateStorageClass(second.to_owned()));
    }
    // Class names recognized by the general-purpose bucket PUT API.
    // This validation does not select a physical storage tier.
    match value {
        "STANDARD"
        | "STANDARD_IA"
        | "ONEZONE_IA"
        | "REDUCED_REDUNDANCY"
        | "INTELLIGENT_TIERING"
        | "GLACIER"
        | "GLACIER_IR"
        | "DEEP_ARCHIVE" => Ok(()),
        "FSX_OPENZFS" => Err(Error::DisallowedStorageClass("FSX_OPENZFS")),
        "FSX_ONTAP" => Err(Error::DisallowedStorageClass("FSX_ONTAP")),
        _ => Err(Error::InvalidStorageClass(value.to_owned())),
    }
}

pub(in crate::http) enum Error {
    Size(WriteSizeError),
    User(UserMetadataError),
    Content(ContentHeaderError),
    Encoding(s3_types::ContentEncodingError),
    DuplicateRedirect(String),
    DuplicateStorageClass(String),
    InvalidStorageClass(String),
    DisallowedStorageClass(&'static str),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::http::contracts) enum MetadataIdentity {
    HeaderSection,
    UserSize,
    SystemSize,
    InvalidUser,
    InvalidEncoding,
    EmptyDecodedWord,
    InvalidContent,
    EmptyRedirect,
    InvalidRedirect,
    DuplicateRedirect,
    DuplicateStorageClass,
    InvalidStorageClass,
    DisallowedStorageClass,
    Encoding,
}

impl Error {
    fn reject(self, put: &SelectedPut) -> Failure {
        use MetadataIdentity as I;
        let (identity, source) = match &self {
            Self::Size(size) => (
                match size {
                    WriteSizeError::Section => I::HeaderSection,
                    WriteSizeError::User(_) => I::UserSize,
                    WriteSizeError::System(_) => I::SystemSize,
                },
                size.diagnostic(),
            ),
            Self::DuplicateRedirect(_) => (
                I::DuplicateRedirect,
                ServerError::InvalidArgument {
                    reason: "Only one header for website redirect location may be specified."
                        .into(),
                },
            ),
            Self::Content(ContentHeaderError::Redirect(error)) => {
                let (kind, message) = match error {
                    WebsiteRedirectLocationError::Empty => (
                        I::EmptyRedirect,
                        "The website redirect location must be non-empty.",
                    ),
                    WebsiteRedirectLocationError::InvalidHeaderBytes
                    | WebsiteRedirectLocationError::InvalidPrefix => {
                        (I::InvalidRedirect, INVALID_REDIRECT_LOCATION_MESSAGE)
                    }
                };
                (
                    kind,
                    ServerError::InvalidRedirectLocation {
                        reason: message.into(),
                    },
                )
            }
            Self::User(error @ UserMetadataError::InvalidEncoding { .. }) => (
                I::InvalidEncoding,
                ServerError::InvalidArgument {
                    reason: error.to_string(),
                },
            ),
            Self::User(error @ UserMetadataError::EmptyDecodedWord) => (
                I::EmptyDecodedWord,
                ServerError::InternalError {
                    reason: error.to_string(),
                },
            ),
            Self::User(
                error @ (UserMetadataError::InvalidValue(_) | UserMetadataError::InvalidEntry(_)),
            ) => (
                I::InvalidUser,
                ServerError::InvalidRequest {
                    reason: error.to_string(),
                },
            ),
            Self::Content(error @ ContentHeaderError::InvalidValue(_)) => (
                I::InvalidContent,
                ServerError::InvalidRequest {
                    reason: error.to_string(),
                },
            ),
            Self::Encoding(error) => (
                I::Encoding,
                ServerError::InternalError {
                    reason: format!(
                        "failed to normalize content-encoding after stripping aws-chunked: {error}"
                    ),
                },
            ),
            Self::InvalidStorageClass(_) => {
                (I::InvalidStorageClass, ServerError::InvalidStorageClass)
            }
            Self::DuplicateStorageClass(_) => {
                (I::DuplicateStorageClass, ServerError::InvalidStorageClass)
            }
            Self::DisallowedStorageClass(name) => (
                I::DisallowedStorageClass,
                ServerError::InvalidArgument {
                    reason: format!("{name} is not allowed."),
                },
            ),
        };
        Failure(FailureKind::PutMetadata(MetadataRejection {
            authority: put.contract.authority(Stage::Validation),
            error: self,
            identity,
            source: Arc::new(source),
        }))
    }
}

pub(in crate::http) struct MetadataRejection {
    authority: Authority,
    error: Error,
    identity: MetadataIdentity,
    source: Arc<ServerError>,
}

impl MetadataRejection {
    pub(in crate::http::contracts) fn authority(&self) -> &Authority {
        &self.authority
    }
    pub(in crate::http::contracts) fn identity(&self) -> MetadataIdentity {
        self.identity
    }
    pub(in crate::http) fn source(&self) -> &Arc<ServerError> {
        &self.source
    }
    pub(in crate::http) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::http) fn ids(&self) -> &WireResponseIds {
        &self.authority.contract.context.wire_ids
    }
    pub(in crate::http) fn resource(&self) -> &str {
        &self.authority.contract.resource
    }
}
