// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

fn reader<const N: usize>(
    chunks: [Result<Vec<u8>, ServerError>; N],
    expected_size: usize,
    expected_crc64: Option<u64>,
) -> ReadHandle {
    let mut handle = ReadHandle::from_buffered_bytes(Vec::new());
    handle.inner = ReadHandleInner::TestChunks(chunks.into());
    handle.expected_size = expected_size;
    handle.expected_crc64 = expected_crc64;
    handle
}

#[test]
fn aggregate_crc_failure_withholds_the_last_content_length_chunk() {
    let mut handle = reader([Ok(b"abc".to_vec()), Ok(b"def".to_vec())], 6, Some(0));
    assert_eq!(handle.next_chunk(3).unwrap().unwrap().as_ref(), b"abc");
    assert!(!handle.is_complete());
    let error = handle.next_chunk(3).unwrap_err();
    assert!(
        matches!(error, ServerError::IntegrityError { expected: 0, .. }),
        "{error:?}"
    );
    assert!(!handle.is_complete());
    assert!(
        handle.next_chunk(3).is_err(),
        "failed reader must not become EOF on a retry"
    );
    assert!(!handle.is_complete());
}

#[test]
fn underlying_extra_data_withholds_the_last_content_length_chunk() {
    let mut handle = reader([Ok(b"abc".to_vec()), Ok(b"x".to_vec())], 3, None);
    let error = handle.next_chunk(3).unwrap_err();
    assert!(
        matches!(
            error,
            ServerError::IntegrityError {
                expected: 3,
                actual: 4,
                ..
            }
        ),
        "{error:?}"
    );
    assert!(!handle.is_complete());
    assert!(handle.next_chunk(3).is_err());
}

#[test]
fn failed_eof_lookahead_cannot_later_report_success_without_the_withheld_chunk() {
    let mut handle = reader(
        [
            Ok(b"abc".to_vec()),
            Err(ServerError::InternalError {
                reason: "deterministic EOF lookahead failure".to_string(),
            }),
        ],
        3,
        Some(checksum::crc64::checksum(b"abc")),
    );
    assert!(handle.next_chunk(3).is_err());
    assert!(!handle.is_complete());
    // Without a failed terminal state, the next inner read would be EOF and
    // length/CRC would match even though no caller ever received "abc".
    assert!(handle.next_chunk(3).is_err());
    assert!(!handle.is_complete());
}

#[test]
fn short_underlying_eof_is_not_success_after_a_valid_prefix() {
    let mut handle = reader([Ok(b"abc".to_vec())], 6, None);
    assert_eq!(handle.next_chunk(3).unwrap().unwrap().as_ref(), b"abc");
    assert!(!handle.is_complete());
    let error = handle.next_chunk(3).unwrap_err();
    assert!(
        matches!(
            error,
            ServerError::IntegrityError {
                expected: 6,
                actual: 3,
                ..
            }
        ),
        "{error:?}"
    );
    assert!(!handle.is_complete());
}

#[test]
fn verified_completion_travels_with_the_last_chunk_not_a_later_poll() {
    let mut handle = reader(
        [Ok(b"abc".to_vec()), Ok(b"def".to_vec())],
        6,
        Some(checksum::crc64::checksum(b"abcdef")),
    );
    assert!(!handle.is_complete());
    assert_eq!(handle.next_chunk(3).unwrap().unwrap().as_ref(), b"abc");
    assert!(!handle.is_complete());
    assert_eq!(handle.next_chunk(3).unwrap().unwrap().as_ref(), b"def");
    assert!(handle.is_complete());
    assert!(handle.next_chunk(3).unwrap().is_none());
    assert!(handle.is_complete());
}

#[test]
fn serialized_buffer_transfer_is_infallible_and_terminal() {
    let mut handle = ReadHandle::from_buffered_bytes(b"already serialized XML".to_vec());
    assert_eq!(
        handle.take_buffered_bytes().unwrap(),
        b"already serialized XML"
    );
    assert!(handle.is_complete());
    assert!(handle.next_chunk(1).unwrap().is_none());
    assert!(handle.take_buffered_bytes().is_none());
}

#[test]
fn serialized_buffer_transfer_does_not_bypass_storage_or_crc_checks() {
    let mut storage = reader(
        [Ok(b"abc".to_vec())],
        3,
        Some(checksum::crc64::checksum(b"abc")),
    );
    assert!(storage.take_buffered_bytes().is_none());
    assert_eq!(storage.next_chunk(3).unwrap().unwrap().as_ref(), b"abc");
    assert!(storage.is_complete());

    let mut checked = ReadHandle::from_buffered_bytes(b"abc".to_vec());
    checked.expected_crc64 = Some(0);
    assert!(checked.take_buffered_bytes().is_none());
    assert!(checked.next_chunk(3).is_err());
    assert!(!checked.is_complete());
}

#[test]
fn zero_sized_poll_is_not_an_eof_proof() {
    let mut handle = ReadHandle::from_buffered_bytes(b"abc".to_vec());
    assert!(handle.next_chunk(0).unwrap().unwrap().as_ref().is_empty());
    assert!(!handle.is_complete());
    assert_eq!(handle.next_chunk(3).unwrap().unwrap().as_ref(), b"abc");
    assert!(handle.is_complete());

    let mut empty = ReadHandle::from_buffered_bytes(Vec::new());
    assert!(!empty.is_complete());
    assert!(empty.next_chunk(1).unwrap().unwrap().as_ref().is_empty());
    assert!(empty.is_complete());
}
