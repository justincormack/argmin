// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#![cfg(feature = "openssl")]

use md5_legacy::Digest as _;
use proptest::prelude::*;

use argmin_crypto::aead::{Aes256GcmKey, AES_256_GCM_KEY_LEN, AES_GCM_NONCE_LEN};
use argmin_crypto::cobblestone::{
    self, Cobblestone256Key, Cobblestone256MessageLayout, COBBLESTONE_CHUNK_LEN,
    COBBLESTONE_COMMITMENT_LEN, COBBLESTONE_FULL_ENCRYPTED_CHUNK_LEN, COBBLESTONE_HEADER_LEN,
    COBBLESTONE_SALT_LEN,
};
use argmin_crypto::digest::{Md5, Sha1, Sha512};
use argmin_crypto::hmac::{self, Sha256Key};
use argmin_crypto::sha256::Sha256;

struct HkdfLength(usize);

impl aws_lc_rs::hkdf::KeyType for HkdfLength {
    fn len(&self) -> usize {
        self.0
    }
}

fn aws_lc_hkdf(salt: &[u8], key_material: &[u8], info: &[u8], output: &mut [u8]) {
    let salt = aws_lc_rs::hkdf::Salt::new(aws_lc_rs::hkdf::HKDF_SHA256, salt);
    let key = salt.extract(key_material);
    let info = [info];
    key.expand(&info, HkdfLength(output.len()))
        .unwrap()
        .fill(output)
        .unwrap();
}

fn aws_lc_hkdf_expand_sha512(key_material: &[u8], info: &[u8], output: &mut [u8]) {
    if key_material.len() > 64 {
        // AWS-LC's Prk API caps keys at 64 bytes. Use its HMAC primitive
        // directly as the independent oracle for OpenSSL's expand-only API.
        let key = aws_lc_rs::hmac::Key::new(aws_lc_rs::hmac::HMAC_SHA512, key_material);
        let mut previous = Vec::new();
        for (counter, chunk) in (1_u8..=255).zip(output.chunks_mut(64)) {
            let mut message = previous;
            message.extend_from_slice(info);
            message.push(counter);
            previous = aws_lc_rs::hmac::sign(&key, &message).as_ref().to_vec();
            chunk.copy_from_slice(&previous[..chunk.len()]);
        }
        return;
    }
    let key = aws_lc_rs::hkdf::Prk::new_less_safe(aws_lc_rs::hkdf::HKDF_SHA512, key_material);
    let info = [info];
    key.expand(&info, HkdfLength(output.len()))
        .unwrap()
        .fill(output)
        .unwrap();
}

fn aws_lc_cobblestone_material(
    input_key: &[u8; AES_256_GCM_KEY_LEN],
    salt: &[u8; COBBLESTONE_SALT_LEN],
    context: &[u8],
) -> ([u8; 32], [u8; 12], [u8; COBBLESTONE_COMMITMENT_LEN]) {
    let mut info = b"c2sp.org/chunked-encryption@v1+AEAD_AES_256_GCM\0".to_vec();
    info.extend_from_slice(salt);
    info.extend_from_slice(context);
    let mut material = [0_u8; 32 + 12 + COBBLESTONE_COMMITMENT_LEN];
    aws_lc_hkdf_expand_sha512(input_key, &info, &mut material);
    (
        material[..32].try_into().unwrap(),
        material[32..44].try_into().unwrap(),
        material[44..].try_into().unwrap(),
    )
}

fn aws_lc_cobblestone_nonce(mut base_nonce: [u8; 12], chunk_index: u64) -> [u8; 12] {
    let counter = chunk_index.to_be_bytes();
    for (nonce_byte, counter_byte) in base_nonce[7..].iter_mut().zip(&counter[3..]) {
        *nonce_byte ^= counter_byte;
    }
    base_nonce
}

fn aws_lc_cobblestone_seal(
    input_key: &[u8; AES_256_GCM_KEY_LEN],
    salt: [u8; COBBLESTONE_SALT_LEN],
    context: &[u8],
    plaintext: &[u8],
) -> Vec<u8> {
    let (aead_key, base_nonce, commitment) = aws_lc_cobblestone_material(input_key, &salt, context);
    let key = aws_lc_rs::aead::LessSafeKey::new(
        aws_lc_rs::aead::UnboundKey::new(&aws_lc_rs::aead::AES_256_GCM, &aead_key).unwrap(),
    );
    let layout = Cobblestone256MessageLayout::from_plaintext_len(plaintext.len() as u64).unwrap();
    let mut ciphertext = Vec::with_capacity(layout.ciphertext_len() as usize);
    ciphertext.extend_from_slice(&salt);
    ciphertext.extend_from_slice(&commitment);
    let (chunks, final_plaintext) = plaintext.as_chunks::<COBBLESTONE_CHUNK_LEN>();
    for (chunk_index, chunk) in chunks.iter().enumerate() {
        let mut encrypted = chunk.to_vec();
        key.seal_in_place_append_tag(
            aws_lc_rs::aead::Nonce::assume_unique_for_key(aws_lc_cobblestone_nonce(
                base_nonce,
                chunk_index as u64,
            )),
            aws_lc_rs::aead::Aad::empty(),
            &mut encrypted,
        )
        .unwrap();
        ciphertext.extend_from_slice(&encrypted);
    }
    let mut final_chunk = final_plaintext.to_vec();
    let final_index = (plaintext.len() / COBBLESTONE_CHUNK_LEN) as u64;
    key.seal_in_place_append_tag(
        aws_lc_rs::aead::Nonce::assume_unique_for_key(aws_lc_cobblestone_nonce(
            base_nonce,
            final_index,
        )),
        aws_lc_rs::aead::Aad::empty(),
        &mut final_chunk,
    )
    .unwrap();
    ciphertext.extend_from_slice(&final_chunk);
    assert_eq!(ciphertext.len(), layout.ciphertext_len() as usize);
    ciphertext
}

fn aws_lc_cobblestone_open(
    input_key: &[u8; AES_256_GCM_KEY_LEN],
    context: &[u8],
    ciphertext: &[u8],
) -> Vec<u8> {
    let layout = Cobblestone256MessageLayout::from_ciphertext_len(ciphertext.len() as u64).unwrap();
    let salt: [u8; COBBLESTONE_SALT_LEN] = ciphertext[..COBBLESTONE_SALT_LEN].try_into().unwrap();
    let (aead_key, base_nonce, commitment) = aws_lc_cobblestone_material(input_key, &salt, context);
    assert_eq!(
        &ciphertext[COBBLESTONE_SALT_LEN..COBBLESTONE_HEADER_LEN],
        commitment
    );
    let key = aws_lc_rs::aead::LessSafeKey::new(
        aws_lc_rs::aead::UnboundKey::new(&aws_lc_rs::aead::AES_256_GCM, &aead_key).unwrap(),
    );
    let mut plaintext = Vec::with_capacity(layout.plaintext_len() as usize);
    for chunk_index in 0..layout.chunk_count() {
        let range = layout.ciphertext_range_for_chunk(chunk_index).unwrap();
        let mut encrypted = ciphertext[range.start as usize..range.end as usize].to_vec();
        let opened = key
            .open_in_place(
                aws_lc_rs::aead::Nonce::assume_unique_for_key(aws_lc_cobblestone_nonce(
                    base_nonce,
                    chunk_index,
                )),
                aws_lc_rs::aead::Aad::empty(),
                &mut encrypted,
            )
            .unwrap();
        plaintext.extend_from_slice(opened);
    }
    plaintext
}

fn update_in_chunks(mut update: impl FnMut(&[u8]), data: &[u8], chunk_size: usize) {
    if data.is_empty() {
        update(data);
        return;
    }
    for chunk in data.chunks(chunk_size.max(1)) {
        update(chunk);
    }
}

proptest! {
    #[test]
    fn message_digests_match_aws_lc_oracles(
        data in proptest::collection::vec(any::<u8>(), 0..32_768),
        chunk_size in 1usize..1024,
    ) {
        prop_assert_eq!(argmin_crypto::provider_name(), "openssl");

        let mut md5 = Md5::new();
        update_in_chunks(|chunk| md5.update(chunk), &data, chunk_size);
        let expected_md5: [u8; 16] = md5_legacy::Md5::digest(&data).into();
        prop_assert_eq!(md5.finalize(), expected_md5);

        let mut sha1 = Sha1::new();
        update_in_chunks(|chunk| sha1.update(chunk), &data, chunk_size);
        let expected_sha1: [u8; 20] = aws_lc_rs::digest::digest(
            &aws_lc_rs::digest::SHA1_FOR_LEGACY_USE_ONLY,
            &data,
        )
        .as_ref()
        .try_into()
        .unwrap();
        prop_assert_eq!(sha1.finalize(), expected_sha1);

        let mut sha256 = Sha256::new();
        update_in_chunks(|chunk| sha256.update(chunk), &data, chunk_size);
        let expected_sha256: [u8; 32] = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, &data)
            .as_ref()
            .try_into()
            .unwrap();
        prop_assert_eq!(sha256.finalize(), expected_sha256);

        let mut sha512 = Sha512::new();
        update_in_chunks(|chunk| sha512.update(chunk), &data, chunk_size);
        let expected_sha512: [u8; 64] = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA512, &data)
            .as_ref()
            .try_into()
            .unwrap();
        prop_assert_eq!(sha512.finalize(), expected_sha512);
    }

    #[test]
    fn hmac_sha256_matches_aws_lc_with_chunk_boundaries(
        key in proptest::collection::vec(any::<u8>(), 0..256),
        data in proptest::collection::vec(any::<u8>(), 0..32_768),
        chunk_size in 1usize..1024,
    ) {
        let key_under_test = Sha256Key::new(&key);
        let expected_key = aws_lc_rs::hmac::Key::new(aws_lc_rs::hmac::HMAC_SHA256, &key);
        let expected = aws_lc_rs::hmac::sign(&expected_key, &data);
        let expected_bytes: [u8; 32] = expected.as_ref().try_into().unwrap();
        prop_assert_eq!(hmac::sha256(&key, &data), expected_bytes);
        prop_assert_eq!(key_under_test.sign(&data), expected_bytes);

        let mut context = key_under_test.context();
        update_in_chunks(|chunk| context.update(chunk), &data, chunk_size);
        let actual = context.finalize();
        prop_assert_eq!(actual, expected_bytes);
        prop_assert!(key_under_test.verify(&data, expected.as_ref()));
    }

    #[test]
    fn aes256_gcm_interoperates_in_both_directions(
        key in any::<[u8; AES_256_GCM_KEY_LEN]>(),
        nonce in any::<[u8; AES_GCM_NONCE_LEN]>(),
        aad in proptest::collection::vec(any::<u8>(), 0..256),
        plaintext in proptest::collection::vec(any::<u8>(), 0..16_384),
    ) {
        let openssl_key = Aes256GcmKey::new(&key).unwrap();
        let aws_lc_key = aws_lc_rs::aead::LessSafeKey::new(
            aws_lc_rs::aead::UnboundKey::new(&aws_lc_rs::aead::AES_256_GCM, &key).unwrap(),
        );

        let mut openssl_ciphertext = plaintext.clone();
        openssl_key
            .seal_in_place_append_tag(nonce, &aad, &mut openssl_ciphertext)
            .unwrap();
        let opened = aws_lc_key
            .open_in_place(
                aws_lc_rs::aead::Nonce::assume_unique_for_key(nonce),
                aws_lc_rs::aead::Aad::from(&aad),
                &mut openssl_ciphertext,
            )
            .unwrap();
        prop_assert_eq!(opened, plaintext.as_slice());

        let mut aws_lc_ciphertext = plaintext.clone();
        aws_lc_key
            .seal_in_place_append_tag(
                aws_lc_rs::aead::Nonce::assume_unique_for_key(nonce),
                aws_lc_rs::aead::Aad::from(&aad),
                &mut aws_lc_ciphertext,
            )
            .unwrap();
        let opened = openssl_key.open_in_place(nonce, &aad, &mut aws_lc_ciphertext).unwrap();
        prop_assert_eq!(opened, plaintext.as_slice());
    }

    #[test]
    fn hkdf_sha256_matches_aws_lc_for_arbitrary_inputs(
        salt in proptest::collection::vec(any::<u8>(), 0..256),
        input_key_material in proptest::collection::vec(any::<u8>(), 0..1024),
        info in proptest::collection::vec(any::<u8>(), 0..256),
    ) {
        let actual = argmin_crypto::hkdf::sha256::<42>(&salt, &input_key_material, &info).unwrap();
        let mut expected = [0; 42];
        aws_lc_hkdf(&salt, &input_key_material, &info, &mut expected);
        prop_assert_eq!(actual, expected);
    }

    #[test]
    fn hkdf_expand_sha512_matches_aws_lc_for_arbitrary_inputs(
        pseudorandom_key in proptest::collection::vec(any::<u8>(), 0..1024),
        info in proptest::collection::vec(any::<u8>(), 0..256),
    ) {
        let actual = argmin_crypto::hkdf::expand_sha512::<76>(&pseudorandom_key, &info).unwrap();
        let mut expected = [0; 76];
        aws_lc_hkdf_expand_sha512(&pseudorandom_key, &info, &mut expected);
        prop_assert_eq!(actual, expected);
    }
}

#[test]
fn hkdf_sha256_matches_aws_lc_across_output_boundaries() {
    let salt = b"provider interop salt";
    let input_key_material = b"provider interop input key material";
    let info = b"provider interop info";

    macro_rules! compare_length {
        ($length:literal) => {{
            let actual =
                argmin_crypto::hkdf::sha256::<$length>(salt, input_key_material, info).unwrap();
            let mut expected = [0; $length];
            aws_lc_hkdf(salt, input_key_material, info, &mut expected);
            assert_eq!(actual, expected);
        }};
    }

    compare_length!(0);
    compare_length!(1);
    compare_length!(31);
    compare_length!(32);
    compare_length!(33);
    compare_length!(255);
}

#[test]
fn cobblestone_256_persisted_bytes_interoperate_in_both_directions() {
    assert_eq!(argmin_crypto::provider_name(), "openssl");
    let input_key = [0x59; AES_256_GCM_KEY_LEN];
    let salt = [0xa7; COBBLESTONE_SALT_LEN];
    let cases = [
        (Vec::new(), Vec::new()),
        (vec![0x01], b"one-byte context".to_vec()),
        (vec![0x7f; COBBLESTONE_CHUNK_LEN - 1], Vec::new()),
        (vec![0x81; COBBLESTONE_CHUNK_LEN], b"boundary".to_vec()),
        (vec![0x42; COBBLESTONE_CHUNK_LEN + 1], Vec::new()),
        (
            vec![0x24; COBBLESTONE_CHUNK_LEN * 2 + 97],
            b"multi-chunk subject context\0with-null".to_vec(),
        ),
    ];

    for (plaintext, context) in cases {
        let openssl_ciphertext = cobblestone::seal(
            &Cobblestone256Key::new(&input_key).unwrap(),
            salt,
            &context,
            &plaintext,
        )
        .unwrap();
        assert_eq!(
            openssl_ciphertext.len(),
            COBBLESTONE_HEADER_LEN
                + plaintext.len()
                + (plaintext.len() / COBBLESTONE_CHUNK_LEN + 1) * 16
        );
        assert!(
            openssl_ciphertext.len()
                < COBBLESTONE_HEADER_LEN
                    + (plaintext.len() / COBBLESTONE_CHUNK_LEN + 1)
                        * COBBLESTONE_FULL_ENCRYPTED_CHUNK_LEN
        );
        assert_eq!(
            aws_lc_cobblestone_open(&input_key, &context, &openssl_ciphertext),
            plaintext
        );

        let aws_lc_ciphertext = aws_lc_cobblestone_seal(&input_key, salt, &context, &plaintext);
        assert_eq!(aws_lc_ciphertext, openssl_ciphertext);
        assert_eq!(
            cobblestone::open(
                Cobblestone256Key::new(&input_key).unwrap(),
                &context,
                &aws_lc_ciphertext,
            )
            .unwrap(),
            plaintext
        );
    }
}
