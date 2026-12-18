// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Shared customer key validation. The selected operation supplies the
//! precedence of managed headers and owns any value echoed on the wire.

use super::*;
use base64::{
    alphabet,
    engine::general_purpose::{GeneralPurpose, PAD, STANDARD},
    Engine,
};

pub(super) enum CustomerError {
    DuplicateAlgorithm(String),
    DuplicateKey(String),
    DuplicateDigest(String),
    MissingAlgorithm,
    MissingKey,
    MissingDigest,
    Insecure,
    InvalidKeyEncoding(String),
    KeyTooShort(String),
    DigestMismatch,
    InvalidAlgorithm(String),
    InvalidKeyLength,
}

struct CustomerHeaders<'a> {
    algorithm: Option<&'a str>,
    key: Option<&'a str>,
    digest: Option<&'a str>,
}

impl<'a> CustomerHeaders<'a> {
    fn unique(req: &'a S3Request, names: [&str; 3]) -> Result<Self, CustomerError> {
        let [algorithm, key, digest] = names;
        if let Some(value) = first_duplicate_header_value(req, algorithm) {
            return Err(CustomerError::DuplicateAlgorithm(value.into()));
        }
        if let Some(value) = first_duplicate_header_value(req, key) {
            return Err(CustomerError::DuplicateKey(value.into()));
        }
        if let Some(value) = first_duplicate_header_value(req, digest) {
            return Err(CustomerError::DuplicateDigest(value.into()));
        }
        Ok(Self {
            algorithm: req.header(algorithm),
            key: req.header(key),
            digest: req.header(digest),
        })
    }

    fn present(&self) -> bool {
        self.algorithm.is_some() || self.key.is_some() || self.digest.is_some()
    }

    fn validate(
        self,
        transport: TransportSecurity,
    ) -> Result<Option<SseCustomerRequest>, CustomerError> {
        if !self.present() {
            return Ok(None);
        }
        CustomerFields {
            algorithm: self.algorithm.ok_or(CustomerError::MissingAlgorithm)?,
            key: self.key.ok_or(CustomerError::MissingKey)?,
            digest: self.digest.ok_or(CustomerError::MissingDigest)?,
        }
        .validate(transport)
        .map(Some)
    }
}

struct CustomerFields<'a> {
    algorithm: &'a str,
    key: &'a str,
    digest: &'a str,
}

// S3 ignores non-Base64 characters in the customer key and only decodes
// complete quartets. Unused padding bits do not contribute to the key.
fn decode_customer_key(value: &str) -> Result<Vec<u8>, CustomerError> {
    const KEY_DECODER: GeneralPurpose = GeneralPurpose::new(
        &alphabet::STANDARD,
        PAD.with_decode_allow_trailing_bits(true),
    );

    if value.is_empty() {
        return Err(CustomerError::KeyTooShort(String::new()));
    }
    if let Ok(bytes) = KEY_DECODER.decode(value) {
        return Ok(bytes);
    }
    let mut symbols: Vec<_> = value
        .bytes()
        .filter(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'='))
        .collect();
    symbols.truncate(symbols.len() / 4 * 4);
    let bytes = KEY_DECODER
        .decode(symbols)
        .map_err(|_| CustomerError::DigestMismatch)?;
    // S3 accounts for one or two explicit padding characters in the
    // original input's quartet capacity. AA= and !AAAA= exceed that
    // capacity, while a tail with no padding contributes no bytes.
    let unpadded = value.trim_end_matches('=');
    let padding = value.len() - unpadded.len();
    if matches!(padding, 1 | 2)
        && unpadded
            .bytes()
            .next_back()
            .is_none_or(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/'))
        && bytes.len() + padding > value.len() / 4 * 3
    {
        return Err(CustomerError::InvalidKeyEncoding(value.to_owned()));
    }
    if bytes.is_empty() {
        return Err(CustomerError::KeyTooShort(value.to_owned()));
    }
    Ok(bytes)
}

impl CustomerFields<'_> {
    fn validate(self, transport: TransportSecurity) -> Result<SseCustomerRequest, CustomerError> {
        if !transport.is_secure() {
            return Err(CustomerError::Insecure);
        }
        // AWS checks the digest before the algorithm and required key length.
        let key = decode_customer_key(self.key)?;
        let actual = argmin_crypto::digest::md5(&key);
        let digest = STANDARD
            .decode(self.digest)
            .map_err(|_| CustomerError::DigestMismatch)?;
        if !auth::constant_time_eq(&digest, &actual) {
            return Err(CustomerError::DigestMismatch);
        }
        if self.algorithm != SSE_CUSTOMER_ALGORITHM {
            return Err(CustomerError::InvalidAlgorithm(self.algorithm.to_owned()));
        }
        let key: [u8; SSE_C_CUSTOMER_KEY_LEN] = key
            .try_into()
            .map_err(|_| CustomerError::InvalidKeyLength)?;
        Ok(SseCustomerRequest::new(key, STANDARD.encode(actual)))
    }
}

const CUSTOMER_HEADERS: [&str; 3] = [
    SSE_C_ALGORITHM_HEADER,
    SSE_C_KEY_HEADER,
    SSE_C_KEY_MD5_HEADER,
];

pub(super) fn customer(req: &S3Request) -> Result<Option<SseCustomerRequest>, CustomerError> {
    customer_with_names(req, CUSTOMER_HEADERS)
}

pub(super) fn customer_with_names(
    req: &S3Request,
    names: [&str; 3],
) -> Result<Option<SseCustomerRequest>, CustomerError> {
    CustomerHeaders::unique(req, names)?.validate(req.transport_security)
}

pub(super) fn form(
    transport: TransportSecurity,
    algorithm: Option<&str>,
    key: Option<&str>,
    digest: Option<&str>,
) -> Result<Option<SseCustomerRequest>, CustomerError> {
    CustomerHeaders {
        algorithm,
        key,
        digest,
    }
    .validate(transport)
}

pub(super) enum PutEncryption {
    Default,
    Customer(SseCustomerRequest),
    Managed(ManagedEncryptionAlgorithm),
}

pub(super) enum PutError {
    Invalid(HeaderRejection),
    Kms,
}

// Only a repeated managed algorithm takes precedence over write
// conditions and checksums. Keep the request for the later validation.
pub(super) struct PutHeaders<'a> {
    req: &'a S3Request,
    method: Option<&'a str>,
}

impl<'a> PutHeaders<'a> {
    pub(super) fn select(req: &'a S3Request) -> Result<Self, HeaderRejection> {
        if let Some(value) = first_duplicate_header_value(req, SSE_HEADER) {
            return Err(HeaderRejection::duplicate_algorithm(
                SSE_HEADER,
                value.into(),
            ));
        }
        Ok(Self {
            req,
            method: req.header(SSE_HEADER),
        })
    }

    pub(super) fn validate(self) -> Result<PutEncryption, PutError> {
        use HeaderIdentity as I;
        use PutError::Invalid;

        let Self { req, method } = self;
        let customer_error = |error: CustomerError| {
            Invalid(error.reject("x-amz-server-side-encryption-customer-key-MD5"))
        };
        if let Some(value) = first_duplicate_header_value(req, SSE_KMS_KEY_ID_HEADER) {
            return Err(Invalid(HeaderRejection::argument(
                I::DuplicateKeyId,
                "only one value should be specified",
                SSE_KMS_KEY_ID_HEADER,
                Some(value.into()),
            )));
        }
        let customer = CustomerHeaders::unique(req, CUSTOMER_HEADERS).map_err(customer_error)?;
        let kms = req.header(SSE_KMS_KEY_ID_HEADER).is_some();
        // Even an incomplete SSE-C declaration conflicts with a managed method.
        if customer.present() {
            if let Some(method) = method {
                return Err(Invalid(HeaderRejection::argument(
                    I::Incompatible,
                    "Server Side Encryption with Customer provided key is incompatible with the encryption method specified",
                    SSE_HEADER, Some(method.into()),
                )));
            }
            if kms {
                return Err(Invalid(HeaderRejection::argument(
                    I::MultipleMethods,
                    "Multiple server side encryption methods are specified, only one method is allowed",
                    SSE_HEADER, Some(String::new()),
                )));
            }
        }
        match method {
            Some("aws:kms" | "aws:kms:dsse") => Err(PutError::Kms),
            _ if kms => Err(Invalid(HeaderRejection::argument(
                I::KeyIdRequiresKms,
                "Server Side Encryption with AWS KMS managed key requires HTTP header x-amz-server-side-encryption : aws:kms",
                SSE_HEADER, method.map(str::to_owned),
            ))),
            Some("AES256") => Ok(PutEncryption::Managed(ManagedEncryptionAlgorithm::Aes256)),
            Some(other) => Err(Invalid(HeaderRejection::argument(
                I::UnsupportedMethod, "The encryption method specified is not supported",
                SSE_HEADER, Some(other.to_owned()),
            ))),
            None => Ok(customer.validate(req.transport_security)
                .map_err(customer_error)?
                .map_or(PutEncryption::Default, PutEncryption::Customer)),
        }
    }
}

impl PutEncryption {
    pub(super) fn request(&self) -> crate::coordinator::WriteEncryptionRequest<'_> {
        use crate::coordinator::WriteEncryptionRequest as Request;
        match self {
            Self::Default => Request::None,
            Self::Customer(request) => Request::SseCustomer(request),
            Self::Managed(algorithm) => Request::Managed(*algorithm),
        }
    }

    pub(super) fn into_customer(self) -> Option<SseCustomerRequest> {
        match self {
            Self::Customer(request) => Some(request),
            Self::Default | Self::Managed(_) => None,
        }
    }
}

// Argument values can include customer input. Only the response renderer
// sees them. Neither the diagnostic nor the lifecycle identity owns a key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum HeaderIdentity {
    DuplicateAlgorithm,
    DuplicateKey,
    DuplicateDigest,
    DuplicateKeyId,
    MissingAlgorithm,
    MissingKey,
    MissingDigest,
    Insecure,
    InvalidKeyEncoding,
    KeyTooShort,
    DigestMismatch,
    InvalidAlgorithm,
    InvalidKeyLength,
    Incompatible,
    MultipleMethods,
    KeyIdRequiresKms,
    UnsupportedMethod,
}

pub(super) struct HeaderRejection {
    identity: HeaderIdentity,
    source: Arc<ServerError>,
    document: HeaderDocument,
}

pub(super) enum HeaderDocument {
    Customer,
    Argument {
        name: &'static str,
        value: Option<String>,
    },
    DuplicateAlgorithm {
        name: &'static str,
        value: String,
    },
}

impl HeaderRejection {
    pub(super) fn source(&self) -> &Arc<ServerError> {
        &self.source
    }
    pub(super) fn identity(&self) -> HeaderIdentity {
        self.identity
    }
    pub(super) fn document(&self) -> &HeaderDocument {
        &self.document
    }

    fn argument(
        identity: HeaderIdentity,
        reason: &'static str,
        name: &'static str,
        value: Option<String>,
    ) -> Self {
        Self {
            identity,
            source: Arc::new(ServerError::InvalidArgument {
                reason: reason.into(),
            }),
            document: HeaderDocument::Argument { name, value },
        }
    }

    fn duplicate_algorithm(name: &'static str, value: String) -> Self {
        Self {
            identity: HeaderIdentity::DuplicateAlgorithm,
            source: Arc::new(ServerError::DuplicateEncryptionAlgorithm),
            document: HeaderDocument::DuplicateAlgorithm { name, value },
        }
    }
}

impl CustomerError {
    pub(super) fn reject_get(self) -> HeaderRejection {
        self.reject(SSE_C_KEY_MD5_HEADER)
    }

    fn reject(self, digest_name: &'static str) -> HeaderRejection {
        use HeaderIdentity as I;
        let (identity, source) = match self {
            Self::DuplicateAlgorithm(value) => {
                return HeaderRejection::duplicate_algorithm(SSE_C_ALGORITHM_HEADER, value);
            }
            Self::DuplicateKey(value) => {
                return HeaderRejection::argument(
                    I::DuplicateKey,
                    "Only one secret key should be specified",
                    SSE_C_KEY_HEADER,
                    Some(value),
                );
            }
            Self::DuplicateDigest(value) => {
                return HeaderRejection::argument(
                    I::DuplicateDigest,
                    "Only one key hash should be specified",
                    digest_name,
                    Some(value),
                );
            }
            Self::MissingAlgorithm => (
                I::MissingAlgorithm,
                ServerError::MissingSseCustomerAlgorithm,
            ),
            Self::MissingKey => (I::MissingKey, ServerError::MissingSseCustomerKey),
            Self::MissingDigest => (I::MissingDigest, ServerError::MissingSseCustomerKeyMd5),
            Self::Insecure => {
                return HeaderRejection::argument(
                    I::Insecure,
                    "Requests specifying Server Side Encryption with Customer provided keys must be made over a secure connection.",
                    SSE_HEADER, None,
                );
            }
            Self::InvalidKeyEncoding(value) => {
                return HeaderRejection::argument(
                    I::InvalidKeyEncoding,
                    "The secret key was improperly encoded. The secret key must be Base64 encoded.",
                    SSE_HEADER,
                    Some(value),
                );
            }
            Self::KeyTooShort(value) => {
                return HeaderRejection::argument(
                    I::KeyTooShort,
                    "The secret key was invalid - too short.",
                    SSE_HEADER,
                    Some(value),
                );
            }
            Self::DigestMismatch => (I::DigestMismatch, ServerError::InvalidSseCustomerKeyMd5),
            Self::InvalidAlgorithm(value) => (
                I::InvalidAlgorithm,
                ServerError::InvalidEncryptionAlgorithmError { value },
            ),
            Self::InvalidKeyLength => {
                return HeaderRejection::argument(
                    I::InvalidKeyLength,
                    "The secret key was invalid for the specified algorithm.",
                    SSE_HEADER,
                    None,
                );
            }
        };
        HeaderRejection {
            identity,
            source: Arc::new(source),
            document: HeaderDocument::Customer,
        }
    }
}

impl From<CustomerError> for ServerError {
    fn from(error: CustomerError) -> Self {
        Arc::into_inner(error.reject(SSE_C_KEY_MD5_HEADER).source)
            .expect("new rejection owns its diagnostic")
    }
}
