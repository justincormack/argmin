// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn validation_permissions_are_operation_and_producer_stage_specific() {
    use ServerError as E;
    use Stage::*;
    let write_headers = [
        E::InvalidRequestHostId {
            reason: String::new(),
        },
        E::DuplicateChecksumHeader {
            header: String::new(),
            value: String::new(),
        },
        E::InvalidRedirectLocation {
            reason: String::new(),
        },
        E::InvalidTag {
            reason: String::new(),
            tag_key: None,
            tag_value: None,
        },
        E::InvalidTaggingHeader {
            value: String::new(),
        },
        E::MetadataTooLargeDetailed {
            size: 1,
            max_size_allowed: 0,
        },
        E::RequestHeaderSectionTooLarge,
        E::HeaderNotImplemented {
            header: String::new(),
        },
        E::QueryParameterNotImplemented {
            query_parameter: String::new(),
        },
    ];
    let common_headers = [
        E::InvalidSseCustomerKeyMd5,
        E::MissingSseCustomerAlgorithm,
        E::MissingSseCustomerKey,
        E::MissingSseCustomerKeyMd5,
        E::InvalidEncryptionAlgorithmError {
            value: String::new(),
        },
        E::InvalidDigest,
        // Buffered GET also calls reject_streaming_fallthrough.
        E::MissingContentLength,
        E::UnsupportedStreamingToken {
            token: String::new(),
        },
    ];
    let read_headers = [
        E::InvalidVersionId {
            argument_name: String::new(),
            argument_value: String::new(),
        },
        E::InvalidManagedEncryptionReadHeader {
            context: crate::http::ManagedEncryptionReadHeaderContext::StandardObjectRead,
            header: crate::http::ManagedEncryptionReadHeader::ServerSideEncryption {
                value: String::new(),
            },
        },
    ];
    let checksums = [
        E::ContentMd5Mismatch,
        E::ChecksumDigestMismatch {
            algorithm: String::new(),
        },
    ];
    let body_errors = [
        E::MalformedChunkedBody {
            reason: String::new(),
        },
        E::IncompleteBody,
        E::PresignedStreamingIncompleteBody {
            expected: 1,
            provided: 0,
        },
        E::PresignedStreamingContentSHA256Mismatch {
            client_hash: String::new(),
            server_hash: String::new(),
        },
        E::MalformedTrailerError {
            reason: String::new(),
        },
    ];
    let size = [E::ObjectTooLarge { size: 1, max: 0 }];
    let unsupported_encryption = [E::NotImplemented {
        feature: String::new(),
    }];
    let argument = [E::InvalidArgument {
        reason: String::new(),
    }];
    let request = [E::InvalidRequest {
        reason: String::new(),
    }];
    let payload_hash = [E::XAmzContentSHA256Mismatch {
        client_hash: String::new(),
        server_hash: String::new(),
    }];
    // These denials originate in PUT coordinator authorization, not generic
    // route admission or GET authorization.
    let write_authorization = [
        E::AccessControlListNotSupported,
        E::SseCBlockedAccessDenied {
            requester_principal: String::new(),
            action: "s3:PutObject".into(),
            resource: String::new(),
        },
    ];
    let object_lock_protection = [E::ObjectLockProtectedAccessDenied];
    let common_authorization = [
        E::AccessDenied,
        E::BucketNotFound {
            name: String::new(),
        },
    ];
    let legacy_aliases = [
        E::BadDigest,
        E::MetadataTooLarge,
        E::InvalidArgumentValue {
            reason: String::new(),
            argument_name: String::new(),
            argument_value: String::new(),
        },
    ];
    let stages = [
        Authentication,
        Admission,
        Routing,
        RequestParsing,
        Validation,
        Execution,
        RequestBody,
        Worker,
        OutgoingPreflight,
        CommittedBody,
        ResponseConversion,
    ];
    for conditional in [false, true] {
        for profile in [
            Profile::Get { conditional },
            Profile::Put {
                conditional,
                body: BodyMode::Buffered,
            },
            Profile::Put {
                conditional,
                body: BodyMode::Streaming,
            },
        ] {
            let contract = Contract {
                context: ResponseTraceMeta::new(
                    crate::http::new_request_trace_context(),
                    Arc::from("host"),
                    "GET",
                    "/",
                    "",
                ),
                profile,
                resource: String::new(),
                conditional_execution: server_core::conditional::ConditionalExecution::new(),
                conditional_request: None,
                first_read: std::sync::Mutex::new(ReadStart::Unprimed),
                _http_admission: None,
            };
            let put = matches!(profile, Profile::Put { .. });
            let streaming = matches!(
                profile,
                Profile::Put {
                    body: BodyMode::Streaming,
                    ..
                }
            );
            for stage in stages {
                for (errors, expected) in [
                    (write_headers.as_slice(), put && stage == Validation),
                    (common_headers.as_slice(), stage == Validation),
                    (read_headers.as_slice(), !put && stage == Validation),
                    (
                        checksums.as_slice(),
                        put && stage == if streaming { RequestBody } else { Validation },
                    ),
                    (body_errors.as_slice(), streaming && stage == RequestBody),
                    (
                        size.as_slice(),
                        streaming && matches!(stage, Validation | RequestBody),
                    ),
                    (
                        unsupported_encryption.as_slice(),
                        put && matches!(stage, Validation | Execution),
                    ),
                    (
                        argument.as_slice(),
                        stage == Validation || (put && stage == Execution),
                    ),
                    (
                        request.as_slice(),
                        matches!(stage, Authentication | Validation | Execution)
                            || (streaming && stage == RequestBody),
                    ),
                    (
                        payload_hash.as_slice(),
                        (!streaming && stage == Authentication)
                            || (streaming && stage == RequestBody),
                    ),
                    (write_authorization.as_slice(), put && stage == Execution),
                    (object_lock_protection.as_slice(), false),
                    (
                        common_authorization.as_slice(),
                        matches!(stage, Admission | Execution),
                    ),
                    (legacy_aliases.as_slice(), false),
                ] {
                    for error in errors {
                        assert_eq!(
                            contract.permits(stage, error),
                            expected,
                            "{profile:?} {stage:?}: {error:?}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn protocol_intake_authority_is_stage_bounded_and_never_operation_authority() {
    use ServerError as E;
    let protocol = Contract::protocol(&ResponseTraceMeta::new(
        crate::http::new_request_trace_context(),
        Arc::from("host"),
        "GET",
        "/",
        "",
    ));
    assert!(protocol.permits(
        Stage::Routing,
        &E::KeyTooLongError {
            size: 1025,
            max_size_allowed: 1024
        }
    ));
    assert!(!protocol.permits(
        Stage::RequestParsing,
        &E::KeyTooLongError {
            size: 1025,
            max_size_allowed: 1024
        }
    ));
    for stage in [
        Stage::Routing,
        Stage::RequestParsing,
        Stage::RequestBody,
        Stage::Execution,
        Stage::OutgoingPreflight,
    ] {
        assert!(!protocol.permits(stage, &E::OperationAborted));
        assert!(!protocol.permits(stage, &E::SlowDown));
    }
    assert!(!protocol.permits(
        Stage::Execution,
        &E::InvalidRequest {
            reason: "not a protocol-owned producer".to_string()
        }
    ));
    assert!(protocol.permits(Stage::Admission, &E::SlowDown));
}
