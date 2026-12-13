// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! HKDF key derivation.

use crate::CryptoError;

const SHA256_LEN: usize = 32;
const SHA512_LEN: usize = 64;

/// Derive `N` bytes using HKDF-SHA256 and one info value.
pub fn sha256<const N: usize>(
    salt: &[u8],
    input_key_material: &[u8],
    info: &[u8],
) -> Result<[u8; N], CryptoError> {
    if N > 255 * SHA256_LEN {
        return Err(CryptoError);
    }

    let mut result = [0; N];
    if N == 0 {
        return Ok(result);
    }

    #[cfg(feature = "openssl")]
    {
        use openssl::pkey::Id;
        use openssl::pkey_ctx::PkeyCtx;

        let mut context = PkeyCtx::new_id(Id::HKDF).map_err(|_| CryptoError)?;
        context.derive_init().map_err(|_| CryptoError)?;
        context
            .set_hkdf_md(openssl::md::Md::sha256())
            .map_err(|_| CryptoError)?;
        context
            .set_hkdf_key(input_key_material)
            .map_err(|_| CryptoError)?;
        context.set_hkdf_salt(salt).map_err(|_| CryptoError)?;
        context.add_hkdf_info(info).map_err(|_| CryptoError)?;
        let written = context.derive(Some(&mut result)).map_err(|_| CryptoError)?;
        if written != N {
            return Err(CryptoError);
        }
    }

    #[cfg(all(feature = "aws-lc-rs", not(feature = "openssl")))]
    {
        struct OutputLength(usize);

        impl aws_lc_rs::hkdf::KeyType for OutputLength {
            fn len(&self) -> usize {
                self.0
            }
        }

        let salt = aws_lc_rs::hkdf::Salt::new(aws_lc_rs::hkdf::HKDF_SHA256, salt);
        let pseudorandom_key = salt.extract(input_key_material);
        let info = [info];
        pseudorandom_key
            .expand(&info, OutputLength(N))
            .map_err(|_| CryptoError)?
            .fill(&mut result)
            .map_err(|_| CryptoError)?;
    }
    Ok(result)
}

/// Derive `N` bytes using HKDF-Expand-SHA512 and one info value.
///
/// Unlike [`sha256`], this accepts an already uniformly random pseudorandom
/// key and deliberately does not perform HKDF-Extract.
pub fn expand_sha512<const N: usize>(
    pseudorandom_key: &[u8],
    info: &[u8],
) -> Result<[u8; N], CryptoError> {
    if N > 255 * SHA512_LEN {
        return Err(CryptoError);
    }

    let mut result = [0; N];
    if N == 0 {
        return Ok(result);
    }

    #[cfg(feature = "openssl")]
    {
        use openssl::md::Md;
        use openssl::pkey::Id;
        use openssl::pkey_ctx::{HkdfMode, PkeyCtx};

        let mut context = PkeyCtx::new_id(Id::HKDF).map_err(|_| CryptoError)?;
        context.derive_init().map_err(|_| CryptoError)?;
        context
            .set_hkdf_mode(HkdfMode::EXPAND_ONLY)
            .map_err(|_| CryptoError)?;
        context.set_hkdf_md(Md::sha512()).map_err(|_| CryptoError)?;
        context
            .set_hkdf_key(pseudorandom_key)
            .map_err(|_| CryptoError)?;
        context.add_hkdf_info(info).map_err(|_| CryptoError)?;
        let written = context.derive(Some(&mut result)).map_err(|_| CryptoError)?;
        if written != N {
            return Err(CryptoError);
        }
    }

    #[cfg(all(feature = "aws-lc-rs", not(feature = "openssl")))]
    {
        // AWS-LC's HKDF Prk constructor panics above 64 bytes. Preserve the
        // existing arbitrary-key-length API using RFC 5869 section 2.3:
        // T(i) = HMAC(PRK, T(i-1) || info || i), with T(0) empty.
        let key = aws_lc_rs::hmac::Key::new(aws_lc_rs::hmac::HMAC_SHA512, pseudorandom_key);
        let mut previous: Option<aws_lc_rs::hmac::Tag> = None;
        for (counter, chunk) in (1_u8..=255).zip(result.chunks_mut(SHA512_LEN)) {
            let mut context = aws_lc_rs::hmac::Context::with_key(&key);
            if let Some(tag) = previous.as_ref() {
                context.update(tag.as_ref());
            }
            context.update(info);
            context.update(&[counter]);
            let tag = context.sign();
            chunk.copy_from_slice(&tag.as_ref()[..chunk.len()]);
            previous = Some(tag);
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc_5869_case_one() {
        let output = sha256::<42>(
            &[
                0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c,
            ],
            &[0x0b; 22],
            &[0xf0, 0xf1, 0xf2, 0xf3, 0xf4, 0xf5, 0xf6, 0xf7, 0xf8, 0xf9],
        )
        .unwrap();
        assert_eq!(
            output,
            [
                0x3c, 0xb2, 0x5f, 0x25, 0xfa, 0xac, 0xd5, 0x7a, 0x90, 0x43, 0x4f, 0x64, 0xd0, 0x36,
                0x2f, 0x2a, 0x2d, 0x2d, 0x0a, 0x90, 0xcf, 0x1a, 0x5a, 0x4c, 0x5d, 0xb0, 0x2d, 0x56,
                0xec, 0xc4, 0xc5, 0xbf, 0x34, 0x00, 0x72, 0x08, 0xd5, 0xb8, 0x87, 0x18, 0x58, 0x65,
            ]
        );
    }

    #[test]
    fn sha512_expand_only_vector() {
        // Keeping the PRK explicit pins expand-only rather than
        // extract-and-expand semantics.
        let pseudorandom_key = [0x0b; 64];
        let info = [0xf0, 0xf1, 0xf2, 0xf3, 0xf4, 0xf5, 0xf6, 0xf7, 0xf8, 0xf9];
        let output = expand_sha512::<42>(&pseudorandom_key, &info).unwrap();
        assert_eq!(
            output,
            [
                0xaf, 0x07, 0xe9, 0xff, 0x7d, 0x30, 0x0e, 0xea, 0xa3, 0x25, 0x85, 0xf2, 0x31, 0xcc,
                0xe6, 0x8b, 0xf7, 0x82, 0xbf, 0xce, 0x25, 0xf4, 0x5c, 0xd2, 0xc4, 0x85, 0x74, 0x44,
                0x76, 0x08, 0x93, 0x81, 0x3d, 0x94, 0xf9, 0x3f, 0x96, 0x6a, 0xf1, 0xc2, 0x45, 0xf9,
            ]
        );
    }

    #[test]
    fn sha512_expand_key_length_boundaries() {
        // Independent Python hashlib/hmac RFC 5869 expansion, pinned by
        // SHA-256 to keep the multi-block vectors compact. Exercise AWS-LC's
        // 64-byte Prk limit and SHA-512 HMAC's 128-byte key block boundary.
        for (length, expected) in [
            (
                0,
                "82ed3e82967b77fa5c4793df4373f32083a9c9051159b22da184ac7104175f8e",
            ),
            (
                32,
                "e850628ff73c67d4a22a1ea6a0b767a6831054238b95779a1737292f7349e705",
            ),
            (
                64,
                "db14d071797194bf78083d37d72efbe57811ae332b3232ddf0fd2af580821a8d",
            ),
            (
                65,
                "d50a191f50e3c39bf3a1136074189d2f8dc8341bb59865f6a58e2338a900f372",
            ),
            (
                128,
                "06bad85262feb08800d3fa6fa7a699be10bcbe70d6a7fd2969a64b41ac52f31d",
            ),
            (
                129,
                "91565740b400d39ff628fafb7375336cd2281a5c926d0fc6f4e28de8145142c5",
            ),
            (
                1024,
                "b78b00e6ca3d5709b20f6fce26f985dea383850db772140d6e29425b8f3dc67c",
            ),
        ] {
            let key: Vec<_> = (0_u8..=255).cycle().take(length).collect();
            let output = expand_sha512::<76>(&key, b"provider interop info").unwrap();
            assert_eq!(
                hex::encode(crate::sha256::digest(&output)),
                expected,
                "key length {length}"
            );
        }
    }

    #[test]
    fn sha512_expand_output_length_boundaries() {
        let key: Vec<_> = (0_u8..65).collect();
        let info = b"provider interop info";
        let expected = hex::decode(concat!(
            "73ccaa13004a8f76254e5be70921f9a64fccaa97cfb7c2ab164a4d08b6fc512fba",
            "966e670a8aa434442a7c0e80afb6594905308954c705d1ae166bb78fe41c70e4",
            "d9a5d0230b0b4ac2c97afb"
        ))
        .unwrap();
        macro_rules! check_length {
            ($length:literal) => {
                assert_eq!(
                    expand_sha512::<$length>(&key, info).unwrap().as_slice(),
                    &expected[..$length]
                );
            };
        }
        check_length!(0);
        check_length!(1);
        check_length!(63);
        check_length!(64);
        check_length!(65);
        check_length!(76);
        let maximum = expand_sha512::<{ 255 * SHA512_LEN }>(&key, info).unwrap();
        assert_eq!(
            hex::encode(crate::sha256::digest(&maximum)),
            "62f501cd456dbe876bd1dc5098715835f3362d0b94a42a84a5c0156ec7109914"
        );
        assert!(expand_sha512::<{ 255 * SHA512_LEN + 1 }>(&key, info).is_err());
    }
}
