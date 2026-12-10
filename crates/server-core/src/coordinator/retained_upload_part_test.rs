// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Coordinator side of the isolated retained UploadPart success canary.
//! Use the real authorization, encryption, and EOF decision. Do not expose
//! a legacy session creation or cleanup path from these owners.

use super::*;
use crate::sse::SseCustomerWriteContext;
use std::num::NonZeroU64;
use std::sync::Arc;
use storage::test_support::{TestRetainedUploadPartBody, TestRetainedUploadPartCohort};
use storage::StorageClusterRouteAdmission;

#[must_use]
pub struct TestPreparedRetainedUploadPart {
    admission: Arc<StorageClusterRouteAdmission>,
    authorized: AuthorizedBeginStreamPart,
    session: storage::SessionId,
}

#[must_use]
pub struct TestRetainedStreamPartBody {
    admission: Arc<StorageClusterRouteAdmission>,
    parked: TestRetainedUploadPartBody,
    sse_customer: Option<SseCustomerWriteContext>,
}

/// Pre-effect rejection: exact parked custody is still available, but this
/// request may not turn it back into a retry or a legacy abort.
#[derive(Debug)]
#[must_use]
pub struct TestRetainedPartPreflightFailure {
    error: ServerError,
    stopped: TestStoppedRetainedUploadPart,
}

#[derive(Debug)]
#[must_use]
pub enum TestRetainedPartWorkerFailure {
    Preflight(Box<TestRetainedPartPreflightFailure>),
    RecoveryRequired(ServerError),
}

#[must_use]
pub struct TestStoppedRetainedUploadPart(TestRetainedUploadPartBody);

impl std::fmt::Debug for TestStoppedRetainedUploadPart {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TestStoppedRetainedUploadPart")
            .finish_non_exhaustive()
    }
}

impl TestStoppedRetainedUploadPart {
    pub fn next_segment(&self) -> (&storage::SessionId, u32) {
        self.0.next_segment()
    }
}

impl TestRetainedPartPreflightFailure {
    pub fn into_parts(self) -> (ServerError, TestStoppedRetainedUploadPart) {
        (self.error, self.stopped)
    }
}

impl Coordinator {
    /// Authorize the actual UploadPart request without publishing a session.
    pub fn prepare_test_retained_upload_part(
        &self,
        admission: Arc<StorageClusterRouteAdmission>,
        req: &BeginStreamPartRequest<'_>,
    ) -> Result<TestPreparedRetainedUploadPart, ServerError> {
        Self::validate_upload_part_number(req.part_number)?;
        self.require_storage_route_admission(&admission)?;
        let route = admission
            .active_multipart_object_route(req.upload.bucket_name_typed(), req.upload.key_typed())
            .map_err(super::super::map_store_failure)?;
        let authorized = self.authorize_stream_part_ingress(&admission, &route, req)?;
        Ok(TestPreparedRetainedUploadPart {
            authorized,
            admission,
            session: Self::random_session_id("failed to generate session ID")?,
        })
    }
}

fn buffered_segment_size(data: &[u8]) -> Result<NonZeroU64, ServerError> {
    NonZeroU64::new(data.len() as u64).ok_or_else(|| ServerError::InvalidRequest {
        reason: "the retained UploadPart success fixture requires a nonempty segment".into(),
    })
}

impl TestPreparedRetainedUploadPart {
    pub fn session_id(&self) -> &storage::SessionId {
        &self.session
    }

    pub fn checksum_algorithm(&self) -> Option<ChecksumAlgorithm> {
        self.authorized.checksum_algorithm
    }

    /// Project the wire headers without sharing the customer key or write context.
    pub fn sse_customer_response_headers(&self) -> Option<crate::sse::SseCustomerResponseHeaders> {
        self.authorized
            .sse_customer
            .as_ref()
            .map(|context| context.request().response_headers())
    }

    pub fn assert_finish_empty(
        self,
        coordinator: &Coordinator,
        fixture: &TestRetainedUploadPartCohort,
        claimed_checksum: Option<&ChecksumClaim>,
        computed_checksum: Option<&RawChecksum>,
    ) -> Result<UploadPartResult, ServerError> {
        coordinator.require_storage_route_admission(&self.admission)?;
        let FinalizeStreamPartOutcome {
            value: mut result,
            last_modified,
        } = fixture
            .assert_empty_part_finished(
                &self.admission,
                self.authorized.upload,
                &self.session,
                |snapshot| {
                    Coordinator::prepare_stream_part_commit(
                        0,
                        checksum::crc64::checksum(&[]),
                        claimed_checksum,
                        computed_checksum,
                        snapshot,
                    )
                },
            )
            .map_err(|error| ServerError::InternalError {
                reason: error.to_string(),
            })?;
        result.last_modified = last_modified;
        Ok(result)
    }

    pub fn assert_start(
        self,
        coordinator: &Coordinator,
        fixture: &TestRetainedUploadPartCohort,
        data: &[u8],
    ) -> Result<TestRetainedStreamPartBody, ServerError> {
        coordinator.require_storage_route_admission(&self.admission)?;
        let size = buffered_segment_size(data)?;
        let AuthorizedBeginStreamPart {
            upload,
            sse_customer,
            ..
        } = self.authorized;
        let parked = fixture
            .assert_buffered_part_started(&self.admission, upload, &self.session, size, |subject| {
                coordinator.prepare_stream_segment_payload(
                    subject,
                    sse_customer.as_ref().map(SseCustomerWriteContext::request),
                    data,
                )
            })
            .map_err(|error| ServerError::InternalError {
                reason: error.to_string(),
            })?;
        Ok(TestRetainedStreamPartBody {
            admission: self.admission,
            parked,
            sse_customer,
        })
    }
}

impl TestRetainedStreamPartBody {
    /// Stop fixture work without making the original admission or an append
    /// or abort entry available to the caller.
    pub fn into_stopped(self) -> TestStoppedRetainedUploadPart {
        TestStoppedRetainedUploadPart(self.parked)
    }

    fn stop(self, error: ServerError) -> Box<TestRetainedPartPreflightFailure> {
        Box::new(TestRetainedPartPreflightFailure {
            error,
            stopped: self.into_stopped(),
        })
    }

    pub fn next_segment(&self) -> (&storage::SessionId, u32) {
        self.parked.next_segment()
    }

    pub fn assert_append(
        self,
        coordinator: &Coordinator,
        fixture: &TestRetainedUploadPartCohort,
        data: &[u8],
    ) -> Result<Self, TestRetainedPartWorkerFailure> {
        let size = match coordinator
            .require_storage_route_admission(&self.admission)
            .and_then(|()| buffered_segment_size(data))
        {
            Ok(size) => size,
            Err(error) => return Err(TestRetainedPartWorkerFailure::Preflight(self.stop(error))),
        };
        let Self {
            admission,
            parked,
            sse_customer,
        } = self;
        let parked = parked
            .assert_append(&admission, fixture, size, |subject| {
                coordinator.prepare_stream_segment_payload(
                    subject,
                    sse_customer.as_ref().map(SseCustomerWriteContext::request),
                    data,
                )
            })
            .map_err(|error| {
                TestRetainedPartWorkerFailure::RecoveryRequired(ServerError::InternalError {
                    reason: error.to_string(),
                })
            })?;
        Ok(Self {
            admission,
            parked,
            sse_customer,
        })
    }

    pub fn assert_finish(
        self,
        coordinator: &Coordinator,
        fixture: &TestRetainedUploadPartCohort,
        total_size: u64,
        crc64: u64,
        claimed_checksum: Option<&ChecksumClaim>,
        computed_checksum: Option<&RawChecksum>,
    ) -> Result<UploadPartResult, TestRetainedPartWorkerFailure> {
        if let Err(error) = coordinator.require_storage_route_admission(&self.admission) {
            return Err(TestRetainedPartWorkerFailure::Preflight(self.stop(error)));
        }
        let FinalizeStreamPartOutcome {
            value: mut result,
            last_modified,
        } = self
            .parked
            .assert_finish(&self.admission, fixture, total_size, crc64, |snapshot| {
                Coordinator::prepare_stream_part_commit(
                    total_size,
                    crc64,
                    claimed_checksum,
                    computed_checksum,
                    snapshot,
                )
            })
            .map_err(|error| {
                TestRetainedPartWorkerFailure::RecoveryRequired(ServerError::InternalError {
                    reason: error.to_string(),
                })
            })?;
        result.last_modified = last_modified;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::{
        test_helpers::requester, test_support::test_sse_customer_validator_config,
        BackgroundWorkerMode, PutObjectPolicyContext,
    };
    use crate::sse::{
        decrypt_authorized_sse_customer_segment_in_place, prepare_managed_encryption_write,
        prepare_sse_customer_write, AuthorizedSegmentRead, ManagedWrappingKeyConfig,
        SseCustomerRequest, StaticManagedKeyProvider,
    };
    use base64::Engine;
    use storage::{BucketName, ObjectEncryption, ObjectKey, OwnerIdentity, UploadId};

    const OWNER: &str = "retained-test-owner";

    fn fixture(
        parent: &std::path::Path,
        customer: Option<&SseCustomerRequest>,
    ) -> (
        Coordinator,
        TestRetainedUploadPartCohort,
        BucketName,
        ObjectKey,
        UploadId,
    ) {
        let bucket = BucketName::try_from("retained-coordinator-part").unwrap();
        let key = ObjectKey::try_from("streaming-part").unwrap();
        let provider = StaticManagedKeyProvider::single(
            ManagedWrappingKeyConfig::from_base64(
                1,
                &base64::engine::general_purpose::STANDARD.encode([23_u8; 32]),
            )
            .unwrap(),
        );
        let validator = customer.map(|_| test_sse_customer_validator_config());
        let encryption = if let Some((customer, validator)) = customer.zip(validator.as_ref()) {
            prepare_sse_customer_write(validator, customer)
                .unwrap()
                .encryption()
                .clone()
        } else {
            prepare_managed_encryption_write(&provider)
                .unwrap()
                .encryption()
                .clone()
        };
        let (cohort, id) = TestRetainedUploadPartCohort::start_with_upload(
            parent,
            &bucket,
            &key,
            OwnerIdentity::from_principal(OWNER),
            encryption,
        )
        .unwrap();
        let coordinator = Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            cohort.route_handle().clone(), "us-east-1".into(), validator, provider, BackgroundWorkerMode::none(),
        ).unwrap();
        (coordinator, cohort, bucket, key, id)
    }

    #[test]
    fn retained_upload_part_coordinator_rejects_unauthorized_before_start() {
        let root = test_util::tempdir();
        let (coordinator, cohort, bucket, key, upload) = fixture(root.path(), None);
        let admission = Arc::new(coordinator.admit_storage_route_for_request().unwrap());
        let result = coordinator.prepare_test_retained_upload_part(
            Arc::clone(&admission),
            &BeginStreamPartRequest {
                upload: MultipartObjectRequest::new(
                    bucket,
                    key,
                    upload,
                    requester("retained-other"),
                    None,
                ),
                part_number: 1,
                policy_context: PutObjectPolicyContext::default(),
                sse_customer: None,
            },
        );
        assert!(matches!(result, Err(ServerError::AccessDenied)));
        drop(admission);
        drop(coordinator);
        cohort.finish_without_stream_work().unwrap();
    }

    #[test]
    fn retained_upload_part_coordinator_authorizes_encrypts_and_finalizes_across_workers() {
        assert_retained_part_across_workers(None);
    }

    fn customer_request(key: [u8; 32]) -> SseCustomerRequest {
        let md5 = argmin_crypto::digest::md5(&key);
        SseCustomerRequest::new(
            key,
            base64::engine::general_purpose::STANDARD.encode(md5.as_ref()),
        )
    }

    #[test]
    fn retained_upload_part_coordinator_finalizes_sse_c_across_workers() {
        assert_retained_part_across_workers(Some(&customer_request([42; 32])));
    }

    #[test]
    fn retained_upload_part_coordinator_rejects_missing_and_wrong_sse_c_before_start() {
        let correct = customer_request([42; 32]);
        let wrong = customer_request([43; 32]);
        for (customer, reason) in [
            (None, "SSE-C headers are required for this multipart upload"),
            (
                Some(&wrong),
                "The provided encryption parameters did not match the ones used originally.",
            ),
        ] {
            let root = test_util::tempdir();
            let (coordinator, cohort, bucket, key, upload) = fixture(root.path(), Some(&correct));
            let admission = Arc::new(coordinator.admit_storage_route_for_request().unwrap());
            let result = coordinator.prepare_test_retained_upload_part(
                admission,
                &BeginStreamPartRequest {
                    upload: MultipartObjectRequest::new(
                        bucket,
                        key,
                        upload,
                        requester(OWNER),
                        None,
                    ),
                    part_number: 1,
                    policy_context: PutObjectPolicyContext::default(),
                    sse_customer: customer,
                },
            );
            assert!(
                matches!(result, Err(ServerError::InvalidRequest { reason: actual }) if actual == reason),
                "expected SSE-C rejection: {reason}"
            );
            drop(coordinator);
            cohort.finish_without_stream_work().unwrap();
        }
    }

    fn assert_retained_part_across_workers(customer: Option<&SseCustomerRequest>) {
        let root = test_util::tempdir();
        let (coordinator, cohort, bucket, key, upload) = fixture(root.path(), customer);
        let subject = || {
            MultipartObjectRequest::new(
                bucket.clone(),
                key.clone(),
                upload.clone(),
                requester(OWNER),
                None,
            )
        };
        let admission = Arc::new(coordinator.admit_storage_route_for_request().unwrap());
        let prepared = coordinator
            .prepare_test_retained_upload_part(
                Arc::clone(&admission),
                &BeginStreamPartRequest {
                    upload: subject(),
                    part_number: 2,
                    policy_context: PutObjectPolicyContext::default(),
                    sse_customer: customer,
                },
            )
            .unwrap();
        assert_eq!(prepared.checksum_algorithm(), None);
        assert_eq!(
            prepared
                .authorized
                .sse_customer
                .as_ref()
                .map(SseCustomerWriteContext::request),
            customer
        );
        let session = prepared.session_id().clone();
        let first = b"first segment";
        let second = b"second segment";
        let body = std::thread::scope(|workers| {
            workers
                .spawn(|| prepared.assert_start(&coordinator, &cohort, first))
                .join()
                .unwrap()
                .unwrap()
        });
        assert_eq!(body.next_segment(), (&session, 1));
        let body = std::thread::scope(|workers| {
            workers
                .spawn(|| body.assert_append(&coordinator, &cohort, second))
                .join()
                .unwrap()
                .unwrap()
        });
        assert_eq!(body.next_segment(), (&session, 2));
        let bytes: Vec<u8> = first.iter().chain(second).copied().collect();
        let total = bytes.len() as u64;
        let crc = checksum::crc64::checksum(&bytes);
        let computed = compute_checksum(ChecksumAlgorithm::Crc32c, &bytes);
        let claim = ChecksumClaim::from_base64(
            computed.algorithm(),
            &base64::engine::general_purpose::STANDARD.encode(computed.bytes()),
        )
        .unwrap();
        let result = std::thread::scope(|workers| {
            workers
                .spawn(|| {
                    body.assert_finish(
                        &coordinator,
                        &cohort,
                        total,
                        crc,
                        Some(&claim),
                        Some(&computed),
                    )
                })
                .join()
                .unwrap()
                .unwrap()
        });
        assert_eq!(result.etag, format_etag(crc));
        assert_eq!(result.checksum.as_ref().unwrap().bytes(), computed.bytes());
        assert_eq!(
            result.managed_encryption,
            customer
                .is_none()
                .then_some(storage::ManagedEncryptionAlgorithm::Aes256)
        );
        let list = coordinator
            .list_parts_on_admitted_route(
                &admission,
                &ListPartsRequest {
                    upload: subject(),
                    max_parts: 10,
                    part_number_marker: None,
                },
            )
            .unwrap();
        assert_eq!(list.parts.len(), 1);
        let part = &list.parts[0];
        assert_eq!(
            (
                part.part_number,
                part.size,
                part.etag.as_str(),
                part.last_modified
            ),
            (2, total, result.etag.as_str(), result.last_modified)
        );
        let segment_sizes = [first.len() as u64, second.len() as u64];
        drop(admission);
        drop(coordinator);
        if let Some(customer) = customer {
            let validator = test_sse_customer_validator_config();
            let wrong = customer_request([43; 32]);
            let mut expected = [first.as_slice(), second.as_slice()]
                .into_iter()
                .enumerate();
            cohort
                .finish_with_streamed_part_readback(
                    2,
                    &segment_sizes,
                    crc,
                    |context, size, mut ciphertext| {
                        let (index, plaintext) =
                            expected.next().expect("no extra persisted segment");
                        assert_eq!(context.segment_index() as usize, index);
                        assert_eq!(size, plaintext.len() as u64);
                        let ObjectEncryption::SseCustomer(state) = context.encryption() else {
                            panic!("persisted retained part must use SSE-C");
                        };
                        let decrypt = |request, buffer: &mut Vec<u8>| {
                            decrypt_authorized_sse_customer_segment_in_place(
                                &validator,
                                state,
                                request,
                                AuthorizedSegmentRead::new(
                                    context.subject(),
                                    context.segment_index(),
                                    plaintext.len(),
                                ),
                                buffer,
                            )
                        };
                        let mut rejected = ciphertext.clone();
                        assert!(matches!(
                            decrypt(&wrong, &mut rejected),
                            Err(ServerError::AccessDenied)
                        ));
                        assert_eq!(rejected, ciphertext);
                        decrypt(customer, &mut ciphertext).unwrap();
                        assert_eq!(ciphertext, plaintext);
                    },
                )
                .unwrap();
            assert!(
                expected.next().is_none(),
                "both persisted segments must be decrypted"
            );
        } else {
            cohort
                .finish_with_streamed_part(2, &segment_sizes, crc)
                .unwrap();
        }
    }
}
