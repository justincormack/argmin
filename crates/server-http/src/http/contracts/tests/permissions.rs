// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn get_selection_only_binds_valid_subjects_to_effective_conditions() {
    use buffered::get_contract_for_test;
    use s3_types::VersionId;

    let mut headers = http::HeaderMap::new();
    headers.insert(http::header::IF_MATCH, "\"etag\"".parse().unwrap());
    for query in [
        "versionId=0",
        "versionId=01",
        "versionId=%2B1",
        "versionId=%2B01",
        "partNumber=10001",
        "%70artNumber=+1",
        "response-content-type=ok&%72esponse-content-type=%ED%A0%80",
        "%76ersionId=bad&versionId=42",
        "response-content-type=%E2%82%AC",
    ] {
        let invalid = get_contract_for_test(query, headers.clone());
        assert!(invalid.conditional_request.is_none(), "{query}");
    }
    let mut mode = headers.clone();
    mode.insert("x-amz-checksum-mode", "enabled".parse().unwrap());
    assert!(get_contract_for_test("", mode.clone())
        .conditional_request
        .is_some());
    mode.append("x-amz-checksum-mode", "ENABLED".parse().unwrap());
    assert!(get_contract_for_test("", mode.clone())
        .conditional_request
        .is_none());
    mode.insert("x-amz-checksum-mode", "DISABLED".parse().unwrap());
    assert!(get_contract_for_test("", mode)
        .conditional_request
        .is_none());

    let mut mixed = headers.clone();
    mixed.insert(http::header::RANGE, "bytes=1-2".parse().unwrap());
    assert!(get_contract_for_test("partNumber=1", mixed)
        .conditional_request
        .is_none());
    for (query, expected) in [
        ("", None),
        ("versionId=null", Some(VersionId::Null)),
        ("versionId=42", Some(VersionId::from_u64(42))),
        ("%76ersionId=42&versionId=1", Some(VersionId::from_u64(42))),
        ("versionId=1&version%49d=42", Some(VersionId::from_u64(1))),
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
        E::InvalidStorageClass,
        E::MetadataTooLarge,
        E::InvalidRedirectLocation {
            reason: String::new(),
        },
        E::MetadataTooLargeDetailed {
            size: 1,
            max_size_allowed: 0,
        },
        E::RequestHeaderSectionTooLarge,
    ];
    let encryption = [
        E::DuplicateEncryptionAlgorithm,
        E::WriteEncryptionUnavailable(server_core::error::WriteEncryptionProvider::Managed),
        E::WriteEncryptionUnavailable(
            server_core::error::WriteEncryptionProvider::CustomerValidator,
        ),
        E::GetEncryption(server_core::error::GetEncryptionError::WrongKey),
        E::GetEncryption(server_core::error::GetEncryptionError::MissingKey),
        E::GetEncryption(server_core::error::GetEncryptionError::UnexpectedKey),
        E::InvalidSseCustomerKeyMd5,
        E::MissingSseCustomerAlgorithm,
        E::MissingSseCustomerKey,
        E::MissingSseCustomerKeyMd5,
        E::InvalidEncryptionAlgorithmError {
            value: String::new(),
        },
        E::InvalidDigest,
    ];
    let missing_length = [E::MissingContentLength];
    let unsupported_token = [E::UnsupportedStreamingToken {
        token: String::new(),
    }];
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
        E::MalformedTrailerError {
            reason: String::new(),
        },
    ];
    let size = [E::ObjectTooLarge { size: 1, max: 0 }];
    let unsupported_encryption = [E::NotImplemented {
        feature: String::new(),
    }];
    let request = [E::InvalidRequest {
        reason: String::new(),
    }];
    let payload_hash = [E::XAmzContentSHA256Mismatch {
        client_hash: String::new(),
        server_hash: String::new(),
    }];
    let blocked = [E::SseCBlockedAccessDenied {
        requester_principal: String::new(),
        action: "s3:PutObject".into(),
        resource: String::new(),
    }];
    let object_lock_protection = [E::ObjectLockProtectedAccessDenied];
    let put_authorization = [
        E::AccessDenied,
        E::BucketNotFound {
            name: String::new(),
        },
    ];
    let excluded_raw_errors = [
        // The raw mapper cannot mint typed PUT or GET validation outcomes.
        E::InvalidChunkSize {
            chunk: 2,
            chunk_size: 1,
            min_size: 8192,
        },
        E::PresignedStreamingContentSHA256Mismatch {
            client_hash: String::new(),
            server_hash: String::new(),
        },
        E::InvalidArgument {
            reason: String::new(),
        },
        E::GetSelection(server_core::error::GetSelectionError::PartNumber),
        E::InvalidRange {
            range_requested: "bytes=20-".into(),
            total_size: 10,
        },
        E::InvalidPartNumber {
            part_number: 2,
            parts_count: 1,
        },
        E::InvalidTag {
            reason: String::new(),
            tag_key: None,
            tag_value: None,
        },
        E::InvalidTaggingHeader {
            value: String::new(),
        },
        E::PutTags(server_core::error::PutTagError::InvalidHeader),
        E::PutTags(server_core::error::PutTagError::InvalidKey),
        E::PutTags(server_core::error::PutTagError::ReservedKey),
        E::PutTags(server_core::error::PutTagError::InvalidValue),
        E::PutTags(server_core::error::PutTagError::TooMany),
        E::HeaderNotImplemented {
            header: String::new(),
        },
        E::QueryParameterNotImplemented {
            query_parameter: String::new(),
        },
        E::InvalidVersionId {
            argument_value: "0".into(),
        },
        E::InvalidManagedEncryptionReadHeader {
            header: crate::http::ManagedEncryptionReadHeader::KmsKeyId {
                value: "key-id".into(),
            },
        },
        E::InvalidRequestHostId {
            reason: String::new(),
        },
        E::DuplicateChecksumHeader {
            header: String::new(),
            value: String::new(),
        },
        E::AccessControlListNotSupported,
        E::MethodNotAllowed,
        E::ObjectNotFound {
            bucket: "bucket".into(),
            key: "key".into(),
        },
        E::VersionNotFound {
            bucket: "bucket".into(),
            key: "key".into(),
            version_id: "null".into(),
        },
        E::DeleteMarkerHit {
            bucket: "bucket".into(),
            key: "key".into(),
        },
        E::GetDeleteMarkerMethodNotAllowed,
        E::WriteObjectLockNotConfigured,
        E::WriteObjectLockRequiresChecksum,
        E::WriteObjectLockHeader(server_core::error::WriteObjectLockError::PastDate),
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
                    (write_headers.as_slice(), false),
                    (missing_length.as_slice(), stage == Validation),
                    (
                        unsupported_token.as_slice(),
                        stage == Validation && !streaming,
                    ),
                    (checksums.as_slice(), false),
                    (body_errors.as_slice(), streaming && stage == RequestBody),
                    (size.as_slice(), streaming && stage == RequestBody),
                    (unsupported_encryption.as_slice(), false),
                    (encryption.as_slice(), false),
                    (blocked.as_slice(), false),
                    (
                        request.as_slice(),
                        matches!(stage, Authentication | Validation | Execution),
                    ),
                    (payload_hash.as_slice(), !put && stage == Authentication),
                    (object_lock_protection.as_slice(), false),
                    (
                        put_authorization.as_slice(),
                        put && matches!(stage, Admission | Execution),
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
    assert!(!protocol.permits(
        Stage::RequestBody,
        &E::InvalidRequest {
            reason: "body collection owns this failure".to_string()
        }
    ));
    assert!(!protocol.permits(
        Stage::RequestBody,
        &E::MaxMessageLengthExceeded {
            max_message_length_bytes: 1,
        }
    ));
    assert!(protocol.permits(Stage::Admission, &E::SlowDown));
}
