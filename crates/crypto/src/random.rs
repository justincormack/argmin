// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Cryptographically secure random bytes.

#[cfg(all(feature = "aws-lc-rs", not(feature = "openssl")))]
use aws_lc_rs::rand::SecureRandom as _;

use crate::CryptoError;

/// Fill `output` using the selected backend's secure random generator.
pub fn fill(output: &mut [u8]) -> Result<(), CryptoError> {
    #[cfg(feature = "openssl")]
    {
        openssl::rand::rand_bytes(output).map_err(|_| CryptoError)
    }
    #[cfg(all(feature = "aws-lc-rs", not(feature = "openssl")))]
    {
        aws_lc_rs::rand::SystemRandom::new()
            .fill(output)
            .map_err(|_| CryptoError)
    }
}
