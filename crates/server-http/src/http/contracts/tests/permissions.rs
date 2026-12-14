// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn put_execution_requires_a_supported_nonempty_condition() {
    let bucket = storage::BucketName::try_from("bucket".to_owned()).unwrap();
    for mode in [BodyMode::Buffered, BodyMode::Streaming] {
        for (value, supported, bound) in [
            (None, true, false),
            (Some("*"), false, false),
            (Some("\"*\""), false, false),
            (Some("\"etag\""), true, true),
        ] {
            let mut headers = http::HeaderMap::new();
            if let Some(value) = value {
                headers.insert(http::header::IF_MATCH, value.parse().unwrap());
            }
            let req = S3Request::new_for_test(
                http::Method::PUT,
                "/bucket/key",
                "",
                headers,
                Vec::new(),
                0,
            );
            let request = ServiceRequest::direct(req, Arc::from("host"));
            let put = SelectedPut::new(&request, &bucket, "key", mode);
            assert_eq!(put.condition.is_ok(), supported);
            assert_eq!(put.contract.conditional_execution().is_some(), bound);
        }
    }
}

#[test]
fn get_version_id_only_binds_valid_subjects_to_effective_conditions() {
    use buffered::get_contract_for_test;
    use s3_types::VersionId;

    let mut headers = http::HeaderMap::new();
    headers.insert(http::header::IF_MATCH, "\"etag\"".parse().unwrap());
    for query in [
        "versionId=0",
        "versionId=01",
        "versionId=%2B1",
        "versionId=%2B01",
    ] {
        let invalid = get_contract_for_test(query, headers.clone());
        assert!(invalid.conditional_request.is_none(), "{query}");
    }
    for (query, expected) in [
        ("", None),
        ("versionId=null", Some(VersionId::Null)),
        ("versionId=42", Some(VersionId::from_u64(42))),
    ] {
        let contract = get_contract_for_test(query, headers.clone());
        assert_eq!(contract.profile, Profile::Get { conditional: true });
        let Some(ConditionalRequest::Read { version, .. }) = &contract.conditional_request else {
            panic!("missing conditional subject for {query}");
        };
        assert_eq!(*version, expected);
    }

    let mut ignored = http::HeaderMap::new();
    ignored.insert(
        http::header::IF_MODIFIED_SINCE,
        "not a date".parse().unwrap(),
    );
    let contract = get_contract_for_test("versionId=42", ignored);
    assert_eq!(contract.profile, Profile::Get { conditional: false });
    assert!(contract.conditional_request.is_none());
}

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
    let excluded_raw_errors = [
        // The raw mapper cannot mint typed GET validation outcomes.
        E::InvalidVersionId {
            argument_value: "0".into(),
        },
        E::InvalidManagedEncryptionReadHeader {
            header: crate::http::ManagedEncryptionReadHeader::KmsKeyId {
                value: "key-id".into(),
            },
        },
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
                    (excluded_raw_errors.as_slice(), false),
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
