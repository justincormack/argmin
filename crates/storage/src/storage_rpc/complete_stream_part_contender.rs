// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only contender capture uses the frozen SUSQ request on a distinct kind.
//! The reply binds the exact request and a complete pending-slot observation.
use super::*;

pub(crate) const MAX_REQUEST_BYTES: usize = complete_stream_part_snapshot::MAX_REQUEST_BYTES;
const MAX_RESPONSE_BYTES: usize = 38 + complete_pending::MAX_RESPONSE_BYTES;
const _: () = assert!(MAX_RESPONSE_BYTES + 6 <= STORAGE_RPC_MAX_PAYLOAD_LEN);

pub(crate) fn encode_response(
    request: &[u8],
    pending: &[u8],
) -> Result<Vec<u8>, StorageRpcPayloadError> {
    complete_stream_part_snapshot::decode_request(request)?;
    complete_pending::decode(pending)?;
    let mut bytes = b"SPTC".to_vec();
    put_u16(&mut bytes, 1);
    bytes.extend_from_slice(&complete_stream_allocation::digest(request));
    bytes.extend_from_slice(pending);
    Ok(bytes)
}

pub(crate) fn decode_response<'a>(
    request: &[u8],
    bytes: &'a [u8],
) -> Result<&'a [u8], StorageRpcPayloadError> {
    complete_stream_part_snapshot::decode_request(request)?;
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(StorageRpcPayloadError::PayloadTooLarge {
            len: bytes.len(),
            limit: MAX_RESPONSE_BYTES,
        });
    }
    let mut input = StorageRpcDecoder::new(bytes);
    if input.read_exact(4)? != b"SPTC"
        || input.read_u16()? != 1
        || input.read_exact(32)? != complete_stream_allocation::digest(request)
    {
        return Err(StorageRpcPayloadError::InvalidResponseEnvelope(
            "stream UploadPart contender request binding",
        ));
    }
    let pending = &bytes[38..];
    complete_pending::decode(pending)?;
    Ok(pending)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> Vec<u8> {
        crate::tests::frozen_hex_fixture(include_str!(
            "testdata/stream_part_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex"
        ))
    }

    #[test]
    fn complete_stream_part_contender_frozen_reply_and_request_binding() {
        let request = request();
        let prefix = crate::tests::frozen_hex_fixture(
            "5350544301006e4fdf1df2d52e84597de863258910aa48c14cbbf315e142403fe1f846a45957",
        );
        // Independent literal pending grammars. The A5 body pins framing, not
        // a valid command; complete-context decoding is exercised by Unix/TLS tests.
        for pending in [
            vec![0, 0],
            vec![1, 8, 7, 6, 5, 4, 3, 2, 1, 1, 0, 0, 0, 0xA5, 1],
        ] {
            let mut literal = prefix.clone();
            literal.extend_from_slice(&pending);
            assert_eq!(encode_response(&request, &pending).unwrap(), literal);
            assert_eq!(decode_response(&request, &literal).unwrap(), pending);
            for len in 0..literal.len() {
                assert!(decode_response(&request, &literal[..len]).is_err());
            }
            for offset in [0, 4, 6, 37] {
                let mut crossed = literal.clone();
                crossed[offset] ^= 1;
                assert!(decode_response(&request, &crossed).is_err());
            }
            literal.push(0);
            assert!(decode_response(&request, &literal).is_err());
        }
        let mut crossed_request = request.clone();
        // Same valid request, different immutable wall cutoff in nested WPRI.
        let decoded = complete_stream_part_snapshot::decode_request(&request).unwrap();
        let mut changed = decoded;
        changed.window.route.deadline.portable_wall_valid_until_ms += 1;
        crossed_request.copy_from_slice(
            complete_stream_part_snapshot::encode_request(&changed)
                .unwrap()
                .bytes(),
        );
        let reply = encode_response(&request, &[0, 0]).unwrap();
        assert!(decode_response(&crossed_request, &reply).is_err());
    }

    #[test]
    fn complete_stream_part_contender_framed_bounds() {
        let kind = StorageRpcMessageKind::StagingStreamPartContender;
        assert_eq!(kind as u16, 196);
        assert_eq!(StorageRpcMessageKind::from_u16(196).unwrap(), kind);
        for extra in [0, 1] {
            let bytes =
                encode_storage_rpc_frame(17, kind, &vec![0; MAX_REQUEST_BYTES + extra]).unwrap();
            let frame = decode_storage_rpc_frame(&bytes).unwrap();
            assert_eq!(
                validate_storage_rpc_request_frame_payload_limit(&frame).is_ok(),
                extra == 0
            );
        }
        let request = request();
        let body = vec![0xA5; crate::metadata_command::context_carrier::MAX_COMPLETE_COMMAND_BYTES];
        let pending = complete_pending::encode(Some((0x1234, &body)), true).unwrap();
        let reply = encode_response(&request, &pending).unwrap();
        assert_eq!(reply.len(), MAX_RESPONSE_BYTES);
        let frame =
            encode_storage_rpc_frame(17, kind, &encode_storage_rpc_success_response(&reply))
                .unwrap();
        let frame = decode_storage_rpc_frame(&frame).unwrap();
        assert_eq!(
            decode_storage_rpc_response_payload(&frame.payload)
                .unwrap()
                .unwrap(),
            reply
        );
        assert_eq!(decode_response(&request, &reply).unwrap(), pending);
        let mut oversized = reply;
        oversized.push(0);
        assert!(matches!(
            decode_response(&request, &oversized),
            Err(StorageRpcPayloadError::PayloadTooLarge { .. })
        ));
    }
}
