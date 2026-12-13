// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Effective S3 operation identities for error-contract selection.
//!
//! Routing alone is insufficient: copy requests share routes with ordinary
//! uploads. This module classifies identities only; it does not yet enforce
//! error contracts or establish validation precedence.

use super::router::{CopySourceHeader, S3Operation};

/// An S3 request surface after route and header discrimination.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum EffectiveRequestKind {
    Smithy(SmithyOperationKind),
    ProtocolOnly(ProtocolOnlyOperationKind),
}

/// HTTP protocol surfaces absent from the S3 Smithy operation model.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ProtocolOnlyOperationKind {
    /// Browser-based multipart/form-data upload (S3 REST POST Object).
    PostObject,
    /// S3 CORS preflight, not an authenticated Smithy operation.
    CorsPreflight,
}

impl ProtocolOnlyOperationKind {
    /// Protocol specification provenance; these are not Smithy mappings.
    #[must_use]
    pub const fn protocol_reference(self) -> &'static str {
        match self {
            Self::PostObject => {
                "https://docs.aws.amazon.com/AmazonS3/latest/API/RESTObjectPOST.html"
            }
            Self::CorsPreflight => {
                "https://docs.aws.amazon.com/AmazonS3/latest/API/RESTOPTIONSobject.html"
            }
        }
    }
}

// Keep route aliases explicit. The exhaustive match deliberately has no
// wildcard, so adding a routed operation requires classifying it here.
macro_rules! smithy_operations {
    ($($route:ident => $smithy:ident),+ $(,)?) => {
        /// One identity per supported S3 Smithy operation, including copies.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        pub enum SmithyOperationKind {
            $($smithy,)+
            PutObject,
            CopyObject,
            UploadPart,
            UploadPartCopy,
        }

        impl SmithyOperationKind {
            /// Exact operation shape name in the S3 Smithy namespace.
            #[must_use]
            pub const fn smithy_name(self) -> &'static str {
                match self {
                    $(Self::$smithy => stringify!($smithy),)+
                    Self::PutObject => "PutObject",
                    Self::CopyObject => "CopyObject",
                    Self::UploadPart => "UploadPart",
                    Self::UploadPartCopy => "UploadPartCopy",
                }
            }

            #[cfg(test)]
            const ALL: &'static [Self] = &[
                $(Self::$smithy,)+
                Self::PutObject, Self::CopyObject, Self::UploadPart, Self::UploadPartCopy,
            ];
        }

        impl S3Operation {
            /// Refine a route using the same copy-source presence discriminator
            /// as dispatch. An empty or invalid copy source is still a copy
            /// request: parsing its value belongs to subsequent validation.
            #[must_use]
            pub fn effective_request_kind(&self, headers: &http::HeaderMap) -> EffectiveRequestKind {
                use EffectiveRequestKind::{ProtocolOnly, Smithy};
                use SmithyOperationKind as S;
                match self {
                    $(Self::$route { .. } => Smithy(S::$smithy),)+
                    Self::PutObject { .. } => Smithy(if CopySourceHeader::present_in(headers) {
                        S::CopyObject
                    } else {
                        S::PutObject
                    }),
                    Self::UploadPart { .. } => Smithy(if CopySourceHeader::present_in(headers) {
                        S::UploadPartCopy
                    } else {
                        S::UploadPart
                    }),
                    Self::PostObject { .. } => ProtocolOnly(ProtocolOnlyOperationKind::PostObject),
                    Self::OptionsRequest { .. } => ProtocolOnly(ProtocolOnlyOperationKind::CorsPreflight),
                }
            }
        }
    };
}

smithy_operations! {
    ListBuckets => ListBuckets,
    CreateBucket => CreateBucket,
    DeleteBucket => DeleteBucket,
    HeadBucket => HeadBucket,
    GetBucketLocation => GetBucketLocation,
    ListObjectsV1 => ListObjects,
    ListObjectsV2 => ListObjectsV2,
    GetObject => GetObject,
    DeleteObject => DeleteObject,
    HeadObject => HeadObject,
    DeleteObjects => DeleteObjects,
    ListObjectVersions => ListObjectVersions,
    PutBucketVersioning => PutBucketVersioning,
    GetBucketVersioning => GetBucketVersioning,
    PutBucketObjectLockConfiguration => PutObjectLockConfiguration,
    GetBucketObjectLockConfiguration => GetObjectLockConfiguration,
    PutBucketEncryption => PutBucketEncryption,
    GetBucketEncryption => GetBucketEncryption,
    DeleteBucketEncryption => DeleteBucketEncryption,
    PutBucketCors => PutBucketCors,
    GetBucketCors => GetBucketCors,
    DeleteBucketCors => DeleteBucketCors,
    PutBucketTagging => PutBucketTagging,
    GetBucketTagging => GetBucketTagging,
    DeleteBucketTagging => DeleteBucketTagging,
    PutBucketAbac => PutBucketAbac,
    GetBucketAbac => GetBucketAbac,
    PutBucketLifecycle => PutBucketLifecycleConfiguration,
    GetBucketLifecycle => GetBucketLifecycleConfiguration,
    DeleteBucketLifecycle => DeleteBucketLifecycle,
    PutObjectTagging => PutObjectTagging,
    GetObjectTagging => GetObjectTagging,
    DeleteObjectTagging => DeleteObjectTagging,
    PutObjectRetention => PutObjectRetention,
    GetObjectRetention => GetObjectRetention,
    PutObjectLegalHold => PutObjectLegalHold,
    GetObjectLegalHold => GetObjectLegalHold,
    PutObjectAcl => PutObjectAcl,
    GetObjectAcl => GetObjectAcl,
    PutBucketPublicAccessBlock => PutPublicAccessBlock,
    GetBucketPublicAccessBlock => GetPublicAccessBlock,
    DeleteBucketPublicAccessBlock => DeletePublicAccessBlock,
    GetBucketAcl => GetBucketAcl,
    PutBucketAcl => PutBucketAcl,
    PutBucketOwnershipControls => PutBucketOwnershipControls,
    GetBucketOwnershipControls => GetBucketOwnershipControls,
    DeleteBucketOwnershipControls => DeleteBucketOwnershipControls,
    GetObjectAttributes => GetObjectAttributes,
    CreateMultipartUpload => CreateMultipartUpload,
    CompleteMultipartUpload => CompleteMultipartUpload,
    AbortMultipartUpload => AbortMultipartUpload,
    ListMultipartUploads => ListMultipartUploads,
    ListParts => ListParts,
    PutBucketPolicy => PutBucketPolicy,
    GetBucketPolicy => GetBucketPolicy,
    GetBucketPolicyStatus => GetBucketPolicyStatus,
    DeleteBucketPolicy => DeleteBucketPolicy,
}

#[cfg(test)]
mod smithy_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::router::route;

    #[test]
    fn smithy_names_are_one_to_one() {
        let names: std::collections::HashSet<_> = SmithyOperationKind::ALL
            .iter()
            .map(|kind| kind.smithy_name())
            .collect();
        assert_eq!(names.len(), SmithyOperationKind::ALL.len());
    }

    #[test]
    fn copy_discriminator_is_presence_not_value() {
        for (query, ordinary, copy) in [
            (
                "",
                SmithyOperationKind::PutObject,
                SmithyOperationKind::CopyObject,
            ),
            (
                "partNumber=1",
                SmithyOperationKind::UploadPart,
                SmithyOperationKind::UploadPartCopy,
            ),
        ] {
            let operation = route("PUT", "/bucket/key", query).unwrap();
            let mut headers = http::HeaderMap::new();
            assert_eq!(
                operation.effective_request_kind(&headers),
                EffectiveRequestKind::Smithy(ordinary)
            );
            for value in ["", "/source/key", "invalid"] {
                headers.insert("X-Amz-Copy-Source", value.parse().unwrap());
                assert_eq!(
                    operation.effective_request_kind(&headers),
                    EffectiveRequestKind::Smithy(copy)
                );
            }
        }
    }

    #[test]
    fn copy_header_does_not_override_query_selected_operation() {
        let mut headers = http::HeaderMap::new();
        headers.insert("x-amz-copy-source", "/source/key".parse().unwrap());
        let operation = route("PUT", "/bucket/key", "tagging&partNumber=1").unwrap();
        assert_eq!(
            operation.effective_request_kind(&headers),
            EffectiveRequestKind::Smithy(SmithyOperationKind::PutObjectTagging)
        );
    }

    #[test]
    fn protocol_only_routes_have_explicit_provenance() {
        for (method, expected) in [
            ("POST", ProtocolOnlyOperationKind::PostObject),
            ("OPTIONS", ProtocolOnlyOperationKind::CorsPreflight),
        ] {
            let operation = route(method, "/bucket", "").unwrap();
            assert_eq!(
                operation.effective_request_kind(&http::HeaderMap::new()),
                EffectiveRequestKind::ProtocolOnly(expected)
            );
            assert!(expected
                .protocol_reference()
                .starts_with("https://docs.aws.amazon.com/"));
        }
    }
}
