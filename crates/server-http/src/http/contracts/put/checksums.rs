// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! The declaration selects the digest once. Only a completed verifier can
//! install checksum metadata or hand a body to a PUT commit.

use super::*;
use base64::Engine;
use checksum::ChecksumHasher;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::http::contracts) enum ChecksumIdentity {
    Duplicate(&'static str),
    Multiple,
    InlineAndTrailer,
    UnsupportedTrailer,
    InvalidInline(ChecksumAlgorithm),
    InvalidTrailer(ChecksumAlgorithm),
    MalformedTrailer,
    InvalidContentMd5,
    MissingSdkValue,
    InvalidSdkAlgorithm,
    ObjectLockRequiresChecksum,
    ContentMd5Mismatch,
    DigestMismatch(ChecksumAlgorithm),
    PayloadHashMismatch,
}

enum DeclarationError {
    Duplicate(&'static str, String),
    Multiple,
    InlineAndTrailer,
    UnsupportedTrailer,
    InvalidInline(ChecksumAlgorithm),
    InvalidContentMd5(String),
    MissingSdkValue,
    InvalidSdkAlgorithm,
}

enum VerificationError {
    MalformedTrailer,
    InvalidTrailer(ChecksumAlgorithm),
    ContentMd5 {
        expected: ContentMd5Claim,
        actual: [u8; 16],
    },
    Digest(ChecksumAlgorithm),
    PayloadHash {
        expected: String,
        actual: String,
    },
}

// Keep the wire-only MD5 fields out of the diagnostic and lifecycle identity.
pub(in crate::http) enum DigestFields {
    Invalid(String),
    Mismatch { expected: String, actual: String },
    None,
}

pub(in crate::http) struct ChecksumRejection {
    authority: Authority,
    identity: ChecksumIdentity,
    source: Arc<ServerError>,
    fields: DigestFields,
}

impl ChecksumRejection {
    pub(super) fn object_lock(authority: Authority) -> Failure {
        Failure(FailureKind::Checksum(Self {
            authority,
            identity: ChecksumIdentity::ObjectLockRequiresChecksum,
            source: Arc::new(ServerError::WriteObjectLockRequiresChecksum),
            fields: DigestFields::None,
        }))
    }

    pub(in crate::http) fn fields(&self) -> &DigestFields {
        &self.fields
    }
    pub(in crate::http) fn source(&self) -> &Arc<ServerError> {
        &self.source
    }
    pub(in crate::http) fn ids(&self) -> &WireResponseIds {
        &self.authority.contract.context.wire_ids
    }
    pub(in crate::http::contracts) fn identity(&self) -> ChecksumIdentity {
        self.identity
    }
    pub(in crate::http::contracts) fn authority(&self) -> &Authority {
        &self.authority
    }

    #[cfg(test)]
    pub(in crate::http::contracts) fn into_source(self) -> Arc<ServerError> {
        self.source
    }
}

impl DeclarationError {
    fn reject(self, put: &SelectedPut) -> Failure {
        use ChecksumIdentity as I;
        let invalid = |reason: &str| ServerError::InvalidRequestHostId {
            reason: reason.to_owned(),
        };
        let mut fields = DigestFields::None;
        let (identity, source) = match self {
            Self::Duplicate(header, value) => (
                I::Duplicate(header),
                ServerError::DuplicateChecksumHeader { header: header.to_owned(), value },
            ),
            Self::Multiple => (
                I::Multiple,
                invalid("Expecting a single x-amz-checksum- header. Multiple checksum Types are not allowed."),
            ),
            Self::InlineAndTrailer => (
                I::InlineAndTrailer,
                invalid("Expecting a single x-amz-checksum- header"),
            ),
            Self::UnsupportedTrailer => (
                I::UnsupportedTrailer,
                invalid("The value specified in the x-amz-trailer header is not supported"),
            ),
            Self::InvalidInline(algorithm) => (
                I::InvalidInline(algorithm),
                invalid(&format!("Value for {} header is invalid.", algorithm.header_name())),
            ),
            Self::InvalidContentMd5(value) => {
                fields = DigestFields::Invalid(value);
                (I::InvalidContentMd5, ServerError::InvalidDigest)
            }
            Self::MissingSdkValue => (I::MissingSdkValue, invalid(SDK_CHECKSUM_MISSING)),
            Self::InvalidSdkAlgorithm => (I::InvalidSdkAlgorithm, invalid(SDK_CHECKSUM_INVALID)),
        };
        Failure(FailureKind::Checksum(ChecksumRejection {
            authority: put.contract.authority(Stage::Validation),
            identity,
            source: Arc::new(source),
            fields,
        }))
    }
}

impl BufferedPutRequest<'_> {
    pub(in crate::http::contracts) fn authentication_failure(&self, error: ServerError) -> Failure {
        let authority = self.contract().authority(Stage::Authentication);
        match error {
            ServerError::XAmzContentSHA256Mismatch {
                client_hash,
                server_hash,
            } => VerificationError::PayloadHash {
                expected: client_hash,
                actual: server_hash,
            }
            .reject(authority),
            other => authority.failure(other),
        }
    }
}

impl VerificationError {
    fn reject(self, authority: Authority) -> Failure {
        use ChecksumIdentity as I;
        let mut fields = DigestFields::None;
        let (identity, source) = match self {
            Self::MalformedTrailer => (
                I::MalformedTrailer,
                ServerError::MalformedTrailerError {
                    reason: "checksum trailer does not match its declaration".into(),
                },
            ),
            Self::InvalidTrailer(a) => (
                I::InvalidTrailer(a),
                ServerError::InvalidRequestHostId {
                    reason: format!("Value for {} trailing header is invalid.", a.header_name()),
                },
            ),
            Self::ContentMd5 { expected, actual } => {
                fields = DigestFields::Mismatch {
                    expected: format!("{:032x}", u128::from_be_bytes(expected.0)),
                    actual: base64::engine::general_purpose::STANDARD.encode(actual),
                };
                (I::ContentMd5Mismatch, ServerError::ContentMd5Mismatch)
            }
            Self::Digest(a) => (
                I::DigestMismatch(a),
                ServerError::ChecksumDigestMismatch {
                    algorithm: a.as_str().into(),
                },
            ),
            Self::PayloadHash { expected, actual } => (
                I::PayloadHashMismatch,
                ServerError::XAmzContentSHA256Mismatch {
                    client_hash: expected,
                    server_hash: actual,
                },
            ),
        };
        Failure(FailureKind::Checksum(ChecksumRejection {
            authority,
            identity,
            source: Arc::new(source),
            fields,
        }))
    }
}

enum Claim {
    Inline(ChecksumClaim),
    Trailer(ChecksumAlgorithm),
}

impl Claim {
    fn algorithm(&self) -> ChecksumAlgorithm {
        match self {
            Self::Inline(claim) => claim.algorithm(),
            Self::Trailer(algorithm) => *algorithm,
        }
    }
}

pub(super) struct Checksums {
    md5: Option<ContentMd5Claim>,
    claim: Option<Claim>,
}

impl Checksums {
    fn trailer_algorithm(value: &str) -> Result<Option<ChecksumAlgorithm>, DeclarationError> {
        // S3 discards trailing empty entries, but leading or interior
        // empty entries are unsupported names. Validate every name before
        // reporting more than one checksum, even for repeated algorithms.
        let names = value.trim_end_matches(',');
        if names.is_empty() {
            return Ok(None);
        }
        let mut selected = None;
        let mut multiple = false;
        for name in names.split(',') {
            let algorithm = ChecksumAlgorithm::from_header_name(name.trim())
                .ok_or(DeclarationError::UnsupportedTrailer)?;
            multiple |= selected.replace(algorithm).is_some();
        }
        if multiple {
            return Err(DeclarationError::Multiple);
        }
        Ok(selected)
    }

    pub(super) fn declaration<'a>(route: &'a PutRoute<'_>) -> Result<Declaration<'a>, Failure> {
        let (put, req, ..) = route.parts();
        let trailer = Declaration::parse_trailer(req).map_err(|error| error.reject(put))?;
        Ok(Declaration { put, req, trailer })
    }

    pub(super) fn lock_declaration(
        &self,
        requested: ObjectLockState,
    ) -> crate::coordinator::WriteObjectLock {
        use crate::coordinator::WriteObjectLock;
        if self.md5.is_some() || self.claim.is_some() {
            WriteObjectLock::PutWithChecksum(requested)
        } else {
            WriteObjectLock::PutWithoutChecksum(requested)
        }
    }

    fn begin(self) -> Verifier {
        Verifier {
            md5: self
                .md5
                .map(|expected| (expected, argmin_crypto::digest::Md5::new())),
            checksum: self.claim.map(|claim| {
                let hasher = ChecksumHasher::new(claim.algorithm());
                (claim, hasher)
            }),
        }
    }
}

pub(super) fn verify_buffered<'a>(
    put: &'a BufferedPutRequest<'_>,
    frontend: &HttpFrontend,
    auth: &AuthContext,
    admission: &'a storage::StorageClusterRouteAdmission,
) -> (
    Result<VerifiedBody<BufferedWrite<'a>>, Failure>,
    crate::coordinator::BucketCorsSource,
) {
    let (authorized, source) = PutRoute::Buffered(put)
        .authorize_scoped(frontend, auth, admission, |_| Ok(()))
        .into_parts();
    let result = (|| {
        let (write, ()) = authorized?;
        let request = put.route().parts().0.request();
        let body = BufferedWrite {
            contract: put.contract(),
            admission,
            bytes: &request.body,
            retain_until_header: request.header(object_lock::DATE),
            metadata: write.metadata,
            condition: write.condition,
            authorized: write.authorized,
            sse_customer: write.sse_customer,
        };
        let mut verifier = write.checksums.begin();
        verifier.update(body.bytes);
        verifier
            .finish(&[], write.system_metadata, body)
            .map_err(|error| error.reject(put.contract().authority(Stage::RequestBody)))
    })();
    (result, source)
}

/// A malformed trailer declaration precedes redirect and storage-class
/// validation. Other digest declarations follow it. Retain the same request
/// and trailer selection across that boundary.
pub(super) struct Declaration<'a> {
    put: &'a SelectedPut,
    req: &'a S3Request,
    trailer: Option<ChecksumAlgorithm>,
}

impl Declaration<'_> {
    fn parse_trailer(req: &S3Request) -> Result<Option<ChecksumAlgorithm>, DeclarationError> {
        const TRAILER: &str = "x-amz-trailer";
        if let Some(value) = first_duplicate_header_value(req, TRAILER) {
            return Err(DeclarationError::Duplicate(TRAILER, value.into()));
        }
        let trailer = Checksums::trailer_algorithm(req.header(TRAILER).unwrap_or_default())?;
        if trailer.is_some() && Self::parse_inline(req)?.is_some() {
            return Err(DeclarationError::InlineAndTrailer);
        }
        Ok(trailer)
    }

    fn parse_inline(req: &S3Request) -> Result<Option<ChecksumClaim>, DeclarationError> {
        use DeclarationError as E;
        inline_checksum_header(req)
            .map_err(|err| match err {
                InlineHeaderError::Duplicate(name, value) => E::Duplicate(name, value),
                InlineHeaderError::Multiple => E::Multiple,
            })?
            .map(|(algorithm, value)| {
                ChecksumClaim::decode(algorithm, value).map_err(|_| E::InvalidInline(algorithm))
            })
            .transpose()
    }

    fn parse_digests(&self) -> Result<Checksums, DeclarationError> {
        use DeclarationError as E;
        const SDK: &str = "x-amz-sdk-checksum-algorithm";
        let req = self.req;
        // For repeated Content-MD5 fields S3 uses the first value.
        let md5 = req
            .header("content-md5")
            .map(|value| {
                ContentMd5Claim::parse(value).ok_or_else(|| E::InvalidContentMd5(value.to_owned()))
            })
            .transpose()?;
        let claim = match self.trailer {
            Some(algorithm) => Some(Claim::Trailer(algorithm)),
            None => Self::parse_inline(req)?.map(Claim::Inline),
        };
        if let Some(value) = first_duplicate_header_value(req, SDK) {
            return Err(E::Duplicate(SDK, value.into()));
        }
        if let Some(name) = req.header(SDK) {
            let algorithm = claim.as_ref().ok_or(E::MissingSdkValue)?.algorithm();
            if !name.eq_ignore_ascii_case(algorithm.as_str()) {
                return Err(E::InvalidSdkAlgorithm);
            }
        }
        Ok(Checksums { md5, claim })
    }

    pub(super) fn finish(self) -> Result<Checksums, Failure> {
        self.parse_digests().map_err(|error| error.reject(self.put))
    }
}

struct Verifier {
    md5: Option<(ContentMd5Claim, argmin_crypto::digest::Md5)>,
    checksum: Option<(Claim, ChecksumHasher)>,
}

/// The payload and checksum metadata are inseparable after verification.
///
/// ```compile_fail,E0616
/// use server_http::http::VerifiedPutBody;
/// fn substitute<T>(mut verified: VerifiedPutBody<T>, other: T) {
///     verified.body = other;
/// }
/// ```
///
/// ```compile_fail,E0451
/// use server_http::http::VerifiedPutBody;
/// fn skip<T>(body: T) -> VerifiedPutBody<T> {
///     VerifiedPutBody { body, metadata: Default::default() }
/// }
/// ```
pub struct VerifiedBody<T> {
    body: T,
    metadata: SystemMetadata,
}

impl<T> VerifiedBody<T> {
    pub(in crate::http) fn body(&self) -> &T {
        &self.body
    }
    pub(in crate::http) fn metadata(&self) -> &SystemMetadata {
        &self.metadata
    }
}

impl Verifier {
    fn update(&mut self, bytes: &[u8]) {
        if let Some((_, hasher)) = &mut self.md5 {
            hasher.update(bytes);
        }
        if let Some((_, hasher)) = &mut self.checksum {
            hasher.update(bytes);
        }
    }

    fn finish<T>(
        self,
        trailers: &[(String, String)],
        mut metadata: SystemMetadata,
        body: T,
    ) -> Result<VerifiedBody<T>, VerificationError> {
        use VerificationError as E;
        let mut trailer = None;
        for (name, value) in trailers {
            let Some((Claim::Trailer(algorithm), _)) = &self.checksum else {
                return Err(E::MalformedTrailer);
            };
            if !name.eq_ignore_ascii_case(algorithm.header_name()) {
                return Err(E::MalformedTrailer);
            }
            // AWS uses the last occurrence of a repeated body trailer.
            trailer = Some(value);
        }
        let expected = match self.checksum {
            None => None,
            Some((claim, hasher)) => {
                let expected = match claim {
                    Claim::Inline(claim) => claim,
                    Claim::Trailer(a) => {
                        ChecksumClaim::decode(a, trailer.ok_or(E::MalformedTrailer)?)
                            .map_err(|_| E::InvalidTrailer(a))?
                    }
                };
                Some((expected, hasher))
            }
        };
        if let Some((expected, hasher)) = self.md5 {
            let mut actual = [0; 16];
            actual.copy_from_slice(hasher.finalize().as_ref());
            if actual != expected.0 {
                return Err(E::ContentMd5 { expected, actual });
            }
        }
        if let Some((expected, hasher)) = expected {
            if expected.expected_bytes() != hasher.finalize().bytes() {
                return Err(E::Digest(expected.algorithm()));
            }
            metadata.set_checksum(expected.algorithm(), None, expected.to_base64());
        }
        Ok(VerifiedBody { body, metadata })
    }
}

/// Only an unstarted verifier may be paired with a fresh segment buffer.
pub(in crate::http) struct PreparedStream {
    ctx: Arc<StreamingPutContext>,
    checksums: Checksums,
    payload_hash: Option<String>,
}

impl PreparedStream {
    pub(super) fn new(ctx: StreamingPutContext, checksums: Checksums, req: &S3Request) -> Self {
        Self {
            ctx: Arc::new(ctx),
            checksums,
            payload_hash: serve::claimed_payload_sha256_from_request(req),
        }
    }

    pub(in crate::http) fn context(&self) -> &Arc<StreamingPutContext> {
        &self.ctx
    }

    pub(in crate::http) fn begin(self) -> StreamingBody {
        StreamingBody {
            ctx: self.ctx,
            verifier: self.checksums.begin(),
            payload_hash: self
                .payload_hash
                .map(|value| (value, checksum::sha256::Sha256::new())),
            crc64: checksum::crc64::Hasher::new(),
            size: 0,
        }
    }
}

/// A streaming PUT owns its original request, digest state and byte count.
/// Neither append workers nor the listener choose a verification algorithm.
pub(in crate::http) struct StreamingBody {
    ctx: Arc<StreamingPutContext>,
    verifier: Verifier,
    payload_hash: Option<(String, checksum::sha256::Sha256)>,
    crc64: checksum::crc64::Hasher,
    size: u64,
}

pub(in crate::http) struct Stream {
    pub(in crate::http) ctx: Arc<StreamingPutContext>,
    pub(in crate::http) crc64: u64,
    pub(in crate::http) size: u64,
}

impl StreamingBody {
    pub(in crate::http) fn context(&self) -> &Arc<StreamingPutContext> {
        &self.ctx
    }

    pub(in crate::http) fn size(&self) -> u64 {
        self.size
    }

    pub(in crate::http) fn update(&mut self, bytes: &[u8]) {
        self.size += bytes.len() as u64;
        self.crc64.update(bytes);
        if let Some((_, hasher)) = &mut self.payload_hash {
            hasher.update(bytes);
        }
        self.verifier.update(bytes);
    }

    pub(in crate::http) fn verify(
        self,
        trailers: &[(String, String)],
    ) -> Result<VerifiedBody<Stream>, Failure> {
        if let Some((expected, hasher)) = self.payload_hash {
            let actual = serve::sha256_hex_from_digest(&hasher.finalize());
            if actual != expected {
                return Err(VerificationError::PayloadHash { expected, actual }
                    .reject(self.ctx.contract.authority(Stage::RequestBody)));
            }
        }
        let metadata = self.ctx.system_metadata.clone();
        let stream = Stream {
            ctx: self.ctx,
            crc64: self.crc64.finalize(),
            size: self.size,
        };
        let contract = Arc::clone(&stream.ctx.contract);
        self.verifier
            .finish(trailers, metadata, stream)
            .map_err(|error| error.reject(contract.authority(Stage::RequestBody)))
    }
}
