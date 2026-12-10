// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use crate::types::{
    BucketName, GenerationId, ObjectEncryption, ObjectEncryptionSubject, ObjectKey, SessionId,
    SseS3ObjectState, UploadId, OBJECT_ENCRYPTION_CHECKSUM_NONCE_LEN,
    OBJECT_ENCRYPTION_WRAPPED_DEK_LEN, OBJECT_ENCRYPTION_WRAP_NONCE_LEN, SESSION_ID_LEN,
    SSE_S3_SEGMENT_NONCE_PREFIX_LEN, SSE_S3_WRAPPED_DEK_LEN, SSE_S3_WRAP_NONCE_LEN, UPLOAD_ID_LEN,
};
use argmin_crypto::{
    aead::Aes256GcmKey,
    cobblestone::{self, Cobblestone256Key, COBBLESTONE_SALT_LEN},
};

mod integration_tests;
mod metadata_tests;
mod property_test_support;
mod shard_tests;

/// Read immutable format evidence, never regenerate it from current structures.
pub(super) fn frozen_hex_fixture(input: &str) -> Vec<u8> {
    let hex = input
        .lines()
        .filter(|line| !line.starts_with('#'))
        .collect::<String>();
    let (pairs, remainder) = hex.as_bytes().as_chunks::<2>();
    assert!(remainder.is_empty(), "incomplete frozen hex byte");
    pairs
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

pub(super) fn bucket_name(name: impl Into<String>) -> BucketName {
    BucketName::try_from(name.into()).expect("storage tests must use valid bucket names")
}

pub(super) fn object_key(key: impl Into<String>) -> ObjectKey {
    ObjectKey::try_from(key.into()).expect("storage tests must use valid object keys")
}

/// Canonical encrypted state for metadata-only fixtures.
///
/// The wrapped key material is intentionally synthetic and cannot be used to read payload.
/// Payload-bearing tests must create encryption state and ciphertext through the production
/// crypto path instead.
pub(super) fn metadata_only_test_encryption() -> ObjectEncryption {
    ObjectEncryption::SseS3(SseS3ObjectState::new(
        1,
        [2; SSE_S3_WRAP_NONCE_LEN],
        [3; SSE_S3_WRAPPED_DEK_LEN],
        [4; SSE_S3_SEGMENT_NONCE_PREFIX_LEN],
    ))
}

/// Canonical terminal encryption state for metadata-only live-object fixtures.
///
/// The wrapped key remains intentionally synthetic. Payload-bearing fixtures
/// must instead use [`SseS3SegmentTestFixture::committed_encryption`] so the
/// subject-bound DEK remains capable of opening their ciphertext.
pub(super) fn committed_metadata_only_test_encryption(
    bucket_incarnation_generation: u64,
    bucket: &BucketName,
    key: &ObjectKey,
    generation_id: GenerationId,
) -> ObjectEncryption {
    let provisional = metadata_only_test_encryption();
    let subject = ObjectEncryptionSubject::standard_object(
        bucket_incarnation_generation,
        bucket,
        key,
        generation_id,
        &provisional,
    );
    provisional
        .bind_committed_object_ciphertexts(
            &subject,
            [0x61; OBJECT_ENCRYPTION_WRAP_NONCE_LEN],
            [0x62; OBJECT_ENCRYPTION_WRAPPED_DEK_LEN],
            [0; OBJECT_ENCRYPTION_CHECKSUM_NONCE_LEN],
            Vec::new(),
        )
        .expect("metadata-only live fixture must admit its exact terminal subject")
}

/// Self-contained command evidence for protocol-only abandonment/certificate
/// tests. No files are written and the source command must not be applied.
/// Its one-segment 1+0 geometry, witness and committed encryption describe real
/// Cobblestone ciphertext; cluster cleanup tests instead stage actual shards.
pub(super) fn direct_put_recovery_source_payload(
    pg_id: crate::PgId,
    reservation_id: SessionId,
    proof: crate::BucketWriteReservationProof,
    key: ObjectKey,
    created_at: u64,
) -> crate::metadata_command::MetadataCommandPayload {
    use crate::metadata_command::{CommitDirectPutObjectCommand, MetadataCommandPayload};
    let bucket = proof.bucket.clone();
    let generation_id = GenerationId::MIN;
    let encrypted = sse_s3_segment_test_fixture(b"", 0);
    let subject = ObjectEncryptionSubject::standard_object(
        proof.bucket_incarnation_generation,
        &bucket,
        &key,
        generation_id,
        &encrypted.encryption,
    );
    let ec = crate::EcShape { k: 1, m: 0 };
    let segment_okh = crate::direct_put_segment_key_hash(&reservation_id, 0);
    let shard_key = crate::ShardKey::new(&segment_okh, generation_id.get(), 0);
    let ack = crate::WriteAck {
        stored_size: encrypted.storage_bytes.len() as u64,
        crc64: encrypted.storage_crc64,
    };
    let witness = crate::types::SegmentShardIntegrityWitness::from_ordered_shard_acks(
        pg_id.get(),
        ec,
        &segment_okh,
        generation_id,
        ack.stored_size,
        ack.crc64,
        &[(&shard_key, ack)],
    )
    .unwrap();
    MetadataCommandPayload::CommitDirectPutObject(Box::new(CommitDirectPutObjectCommand {
        object: crate::PutLiveObjectReq {
            bucket: bucket.clone(),
            key: key.clone(),
            version_id: crate::VersionId::Null,
            owner: crate::OwnerIdentity::from_principal("owner"),
            acl_grants: crate::AclGrants::default(),
            public_read: false,
            generation_id,
            size: 0,
            etag: crate::ObjectEtag::single_part(encrypted.payload_crc64),
            ec,
            layout: crate::ObjectLayout::Standard,
            tags: None,
            metadata_blob: Some(crate::SerializedMetadataBlob::default()),
            system_metadata_blob: Some(crate::SerializedSystemMetadataBlob::default()),
            object_lock: crate::ObjectLockState::default(),
            encryption: encrypted.committed_encryption(&subject),
        },
        segments: vec![crate::ObjectSegmentRecord {
            bucket,
            key,
            version_id: crate::VersionId::Null,
            segment_index: 0,
            size: 0,
            segment_crc64: encrypted.storage_crc64,
            segment_okh,
            segment_vid: generation_id,
            data_pg_id: pg_id.get(),
            placement_cluster_epoch: proof.cluster_epoch,
            ec_k: ec.k,
            ec_m: ec.m,
            shard_integrity: Some(witness.durable_record()),
        }],
        generation_reservation_id: reservation_id,
        write_sequence: 1,
        last_modified_millis: created_at,
        stale_payload: None,
        bucket_write_reservation: proof,
    }))
}

pub(super) struct SseS3SegmentTestFixture {
    pub encryption: ObjectEncryption,
    pub storage_bytes: Vec<u8>,
    pub logical_size: u64,
    pub storage_crc64: u64,
    pub payload_crc64: u64,
    wrapping_key: [u8; 32],
    dek: [u8; 32],
    payload_aead_context: Vec<u8>,
}

impl SseS3SegmentTestFixture {
    /// Open bytes read back from durable shards using the committed row's DEK.
    /// The wrap context is captured before consuming the storage-minted subject.
    pub(super) fn open_committed_payload(
        &self,
        encryption: &ObjectEncryption,
        wrap_context: &[u8],
        ciphertext: &[u8],
    ) -> Vec<u8> {
        assert_eq!(
            encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ObjectSubjectV2
        );
        self.open_wrapped_payload(encryption, wrap_context, ciphertext)
    }

    /// In-progress MPUs retain the provisional wrap through UploadPart. Read
    /// the actual stored DEK, not the fixture's plaintext copy of that key.
    pub(super) fn open_provisional_payload(
        &self,
        encryption: &ObjectEncryption,
        ciphertext: &[u8],
    ) -> Vec<u8> {
        assert_eq!(
            encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ProvisionalV1
        );
        self.open_wrapped_payload(encryption, b"argmin:sse-s3:wrap:v1", ciphertext)
    }

    fn open_wrapped_payload(
        &self,
        encryption: &ObjectEncryption,
        wrap_context: &[u8],
        ciphertext: &[u8],
    ) -> Vec<u8> {
        let ObjectEncryption::SseS3(state) = encryption else {
            panic!("expected SSE-S3 fixture");
        };
        let mut wrapped = state.wrapped_dek().to_vec();
        let dek = Aes256GcmKey::new(&self.wrapping_key)
            .unwrap()
            .open_in_place(*state.wrap_nonce(), wrap_context, &mut wrapped)
            .expect("durable encryption must unwrap");
        cobblestone::open(
            Cobblestone256Key::new(dek).unwrap(),
            &self.payload_aead_context,
            ciphertext,
        )
        .expect("durable payload must authenticate")
    }

    /// Encrypt actual bytes against a storage-minted sole-segment subject.
    /// Used by candidate request integration, not metadata-only fixtures.
    pub(super) fn encrypt_for_subject(
        &mut self,
        subject: &crate::SegmentEncryptionSubject,
        plaintext: &[u8],
    ) {
        self.encrypt_standard_segment_for_subject(subject, 0, plaintext);
    }

    pub(super) fn encrypt_standard_segment_for_subject(
        &mut self,
        subject: &crate::SegmentEncryptionSubject,
        segment_index: u32,
        plaintext: &[u8],
    ) {
        assert!(subject.matches_standard_object_segment(
            &self.encryption,
            segment_index,
            plaintext.len() as u64
        ));
        self.encrypt_subject_bytes(subject, plaintext);
    }

    pub(super) fn encrypt_multipart_segment_for_subject(
        &mut self,
        subject: &crate::SegmentEncryptionSubject,
        upload_id: &crate::UploadId,
        part_number: u32,
        generation: GenerationId,
        segment_index: u32,
        plaintext: &[u8],
    ) {
        assert!(subject.matches_multipart_part_segment(
            &self.encryption,
            upload_id,
            part_number,
            generation,
            segment_index,
            plaintext.len() as u64,
        ));
        self.encrypt_subject_bytes(subject, plaintext);
    }

    pub(super) fn encrypt_part_from_ingress(
        &mut self,
        context: crate::StreamSegmentEncryptionContext<'_>,
        plaintext: &[u8],
    ) -> (Vec<u8>, u64) {
        assert!(context.matches_encryption_and_length(&self.encryption, plaintext.len() as u64));
        self.encrypt_subject_bytes(context.subject(), plaintext);
        (self.storage_bytes.clone(), self.payload_crc64)
    }

    fn encrypt_subject_bytes(
        &mut self,
        subject: &crate::SegmentEncryptionSubject,
        plaintext: &[u8],
    ) {
        self.payload_aead_context = subject.payload_aead_context().to_vec();
        self.storage_bytes = cobblestone::seal(
            &Cobblestone256Key::new(&self.dek).unwrap(),
            [0x56; COBBLESTONE_SALT_LEN],
            &self.payload_aead_context,
            plaintext,
        )
        .unwrap();
        self.logical_size = plaintext.len() as u64;
        self.storage_crc64 = checksum::crc64::checksum(&self.storage_bytes);
        self.payload_crc64 = checksum::crc64::checksum(plaintext);
    }

    /// Rewraps this fixture's actual DEK under an exact committed-object subject.
    ///
    /// Payload-bearing fixtures must use this transition instead of fabricating wrapped bytes:
    /// the returned metadata remains capable of decrypting `storage_bytes`.
    pub(super) fn committed_encryption(
        &self,
        subject: &ObjectEncryptionSubject,
    ) -> ObjectEncryption {
        self.committed_encryption_evidence(subject)
            .encryption()
            .clone()
    }

    pub(super) fn committed_encryption_evidence(
        &self,
        subject: &ObjectEncryptionSubject,
    ) -> crate::types::CommittedObjectEncryption {
        let wrap_nonce = [0x55; SSE_S3_WRAP_NONCE_LEN];
        let mut wrapped_dek = self.dek.to_vec();
        Aes256GcmKey::new(&self.wrapping_key)
            .expect("test wrapping key must be valid")
            .seal_in_place_append_tag(
                wrap_nonce,
                subject.dek_wrap_subject().aead_context(),
                &mut wrapped_dek,
            )
            .expect("test committed DEK wrapping must succeed");
        let wrapped_dek: [u8; SSE_S3_WRAPPED_DEK_LEN] = wrapped_dek
            .try_into()
            .expect("AES-GCM wrapped DEK must have the durable length");
        let committed = self
            .encryption
            .bind_committed_object_ciphertexts_with_evidence(
                subject,
                wrap_nonce,
                wrapped_dek,
                [0; crate::OBJECT_ENCRYPTION_CHECKSUM_NONCE_LEN],
                Vec::new(),
            )
            .expect("payload fixture must admit its exact committed subject");

        let ObjectEncryption::SseS3(state) = committed.encryption() else {
            unreachable!("SSE-S3 fixture must remain SSE-S3");
        };
        let mut unwrapped = state.wrapped_dek().to_vec();
        let opened = Aes256GcmKey::new(&self.wrapping_key)
            .expect("test wrapping key must be valid")
            .open_in_place(
                *state.wrap_nonce(),
                subject.dek_wrap_subject().aead_context(),
                &mut unwrapped,
            )
            .expect("committed payload fixture DEK must remain decryptable");
        assert_eq!(opened, self.dek);

        let plaintext = cobblestone::open(
            Cobblestone256Key::new(opened).expect("unwrapped test DEK must be valid"),
            &self.payload_aead_context,
            &self.storage_bytes,
        )
        .expect("committed payload fixture ciphertext must remain decryptable");
        assert_eq!(plaintext.len() as u64, self.logical_size);
        assert_eq!(checksum::crc64::checksum(&plaintext), self.payload_crc64);
        committed
    }
}

/// Build a storage-layer Cobblestone SSE-S3 fixture.
///
/// Unlike `metadata_only_test_encryption`, the wrapped DEK and ciphertext are coherent and use
/// the sole current payload framing. The storage crate does not own a production S3 crypto
/// provider, so these physical-storage tests use a private fixture context; server-core tests
/// exercise the exact storage-minted logical subject used by production.
pub(super) fn sse_s3_segment_test_fixture(
    plaintext: &[u8],
    segment_index: u32,
) -> SseS3SegmentTestFixture {
    sse_s3_scoped_segment_test_fixture(plaintext, 0, segment_index)
}

/// Build a production-compatible Cobblestone SSE-S3 multipart-part fixture.
pub(super) fn sse_s3_multipart_segment_test_fixture(
    plaintext: &[u8],
    part_number: u16,
    segment_index: u32,
) -> SseS3SegmentTestFixture {
    assert!(part_number > 0, "multipart part numbers are positive");
    sse_s3_scoped_segment_test_fixture(plaintext, part_number, segment_index)
}

fn sse_s3_scoped_segment_test_fixture(
    plaintext: &[u8],
    segment_scope: u16,
    segment_index: u32,
) -> SseS3SegmentTestFixture {
    const MANAGED_WRAP_AAD: &[u8] = b"argmin:sse-s3:wrap:v1";

    let wrapping_key = [0x11; 32];
    let dek = [0x22; 32];
    let wrap_nonce = [0x33; SSE_S3_WRAP_NONCE_LEN];
    let segment_nonce_prefix = [0x44; SSE_S3_SEGMENT_NONCE_PREFIX_LEN];

    let mut wrapped_dek = dek.to_vec();
    Aes256GcmKey::new(&wrapping_key)
        .expect("test wrapping key must be valid")
        .seal_in_place_append_tag(wrap_nonce, MANAGED_WRAP_AAD, &mut wrapped_dek)
        .expect("test DEK wrapping must succeed");
    let wrapped_dek: [u8; SSE_S3_WRAPPED_DEK_LEN] = wrapped_dek
        .try_into()
        .expect("AES-GCM wrapped DEK must have the durable length");

    let mut payload_aead_context = b"argmin:storage-test:cobblestone:v1".to_vec();
    payload_aead_context.extend_from_slice(&segment_scope.to_be_bytes());
    payload_aead_context.extend_from_slice(&segment_index.to_be_bytes());
    let mut salt = [0x55; COBBLESTONE_SALT_LEN];
    salt[..2].copy_from_slice(&segment_scope.to_be_bytes());
    salt[2..6].copy_from_slice(&segment_index.to_be_bytes());
    let storage_bytes = cobblestone::seal(
        &Cobblestone256Key::new(&dek).expect("test DEK must be valid"),
        salt,
        &payload_aead_context,
        plaintext,
    )
    .expect("test segment encryption must succeed");

    SseS3SegmentTestFixture {
        encryption: ObjectEncryption::SseS3(SseS3ObjectState::new(
            7,
            wrap_nonce,
            wrapped_dek,
            segment_nonce_prefix,
        )),
        logical_size: plaintext.len() as u64,
        storage_crc64: checksum::crc64::checksum(&storage_bytes),
        payload_crc64: checksum::crc64::checksum(plaintext),
        storage_bytes,
        wrapping_key,
        dek,
        payload_aead_context,
    }
}

#[test]
fn payload_fixture_committed_rewrap_preserves_decryptable_dek_and_ciphertext() {
    let plaintext = b"payload fixture terminal rewrap canary";
    let segment_index = 3;
    let fixture = sse_s3_segment_test_fixture(plaintext, segment_index);
    let bucket = bucket_name("payload-fixture-rewrap");
    let key = object_key("object");
    let subject = ObjectEncryptionSubject::standard_object(
        7,
        &bucket,
        &key,
        crate::GenerationId::MIN,
        &fixture.encryption,
    );
    let committed = fixture.committed_encryption(&subject);
    let ObjectEncryption::SseS3(state) = committed else {
        unreachable!("SSE-S3 fixture must remain SSE-S3");
    };

    let mut wrapped_dek = state.wrapped_dek().to_vec();
    let dek = Aes256GcmKey::new(&[0x11; 32])
        .unwrap()
        .open_in_place(
            *state.wrap_nonce(),
            subject.dek_wrap_subject().aead_context(),
            &mut wrapped_dek,
        )
        .expect("the committed subject must unwrap the fixture DEK");
    let mut dek_bytes = [0; 32];
    dek_bytes.copy_from_slice(dek);

    let opened = cobblestone::open(
        Cobblestone256Key::new(&dek_bytes).unwrap(),
        &fixture.payload_aead_context,
        &fixture.storage_bytes,
    )
    .expect("the rewrapped DEK must decrypt the retained ciphertext");
    assert_eq!(opened, plaintext);
}

pub(crate) fn object_tags(xml: &str) -> crate::SerializedTagSet {
    let tags = s3_types::TagSet::parse_canonical_xml(xml, s3_types::MAX_OBJECT_TAGS)
        .expect("storage tests must use valid object tags");
    crate::SerializedTagSet::from_tag_set(tags)
        .expect("storage tests must respect the object tag count limit")
}

pub(super) fn multipart_upload_id(upload_id: impl Into<String>) -> UploadId {
    let upload_id = upload_id.into();
    let mut encoded = String::with_capacity(UPLOAD_ID_LEN);
    for byte in upload_id.bytes() {
        use std::fmt::Write;
        write!(encoded, "{byte:02x}").unwrap();
    }
    encoded.extend(std::iter::repeat_n(
        '.',
        UPLOAD_ID_LEN.saturating_sub(encoded.len()),
    ));
    UploadId::try_from(encoded).expect("storage tests must use valid upload IDs")
}

pub(super) fn stream_session_id(session_id: impl Into<String>) -> SessionId {
    let session_id = session_id.into();
    let mut encoded = String::with_capacity(SESSION_ID_LEN);
    for byte in session_id.bytes() {
        use std::fmt::Write;
        write!(encoded, "{byte:02x}").unwrap();
    }
    encoded.extend(std::iter::repeat_n(
        '0',
        SESSION_ID_LEN.saturating_sub(encoded.len()),
    ));
    SessionId::try_from(encoded).expect("storage tests must use valid session IDs")
}
