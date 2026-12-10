// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Kind 201 uses the frozen SPSQ request and a domain-distinct confirmation.
//! The reply carries the exact installed command, not a cleanup receipt.
use super::*;
use complete_applied as command;

const HEADER_BYTES: usize = 38;
const MAX_RESPONSE_BYTES: usize = HEADER_BYTES + command::MAX_REQUEST_BYTES;
const _: () = assert!(MAX_RESPONSE_BYTES + 6 <= STORAGE_RPC_MAX_PAYLOAD_LEN);

fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope("parked PUT abort installation confirmation")
}

fn require_route(
    request: &[u8],
    reply: &command::BorrowedRequest<'_>,
) -> Result<(), StorageRpcPayloadError> {
    let route = complete_stream_put_snapshot::decode_request(request)?
        .window
        .route;
    if (reply.node_id, reply.epoch, reply.pg_id) != (route.node, route.epoch, route.pg) {
        return Err(invalid());
    }
    Ok(())
}

pub(crate) fn encode_response(
    request: &[u8],
    reply: command::BorrowedRequest<'_>,
) -> Result<Vec<u8>, StorageRpcPayloadError> {
    require_route(request, &reply)?;
    encode_bound_response(b"PAIC", request, reply)
}

pub(super) fn encode_bound_response(
    magic: &[u8; 4],
    request: &[u8],
    reply: command::BorrowedRequest<'_>,
) -> Result<Vec<u8>, StorageRpcPayloadError> {
    let payload = command::encode(reply)?;
    let mut bytes = magic.to_vec();
    put_u16(&mut bytes, 1);
    bytes.extend_from_slice(&checksum::sha256::digest(request));
    bytes.extend_from_slice(&payload);
    Ok(bytes)
}

pub(crate) fn decode_response<'a>(
    request: &[u8],
    bytes: &'a [u8],
) -> Result<command::BorrowedRequest<'a>, StorageRpcPayloadError> {
    let reply = decode_bound_response(b"PAIC", request, bytes, invalid)?;
    require_route(request, &reply)?;
    Ok(reply)
}

pub(super) fn decode_bound_response<'a>(
    magic: &[u8; 4],
    request: &[u8],
    bytes: &'a [u8],
    invalid: fn() -> StorageRpcPayloadError,
) -> Result<command::BorrowedRequest<'a>, StorageRpcPayloadError> {
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(StorageRpcPayloadError::PayloadTooLarge {
            len: bytes.len(),
            limit: MAX_RESPONSE_BYTES,
        });
    }
    let mut input = StorageRpcDecoder::new(bytes);
    if input.read_exact(4)? != magic
        || input.read_u16()? != 1
        || input.read_exact(32)? != checksum::sha256::digest(request)
    {
        return Err(invalid());
    }
    command::decode(&bytes[HEADER_BYTES..])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::frozen_hex_fixture as hex;

    #[test]
    fn complete_parked_put_abort_v1_frozen_frames_and_binding() {
        let kind = StorageRpcMessageKind::StagingParkedPutAbortInstall;
        assert_eq!(kind as u16, 201);
        assert_eq!(StorageRpcMessageKind::from_u16(201).unwrap(), kind);
        let request = hex(include_str!(
            "testdata/stream_put_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex"
        ));
        // Wire-only specimen; the one-byte carrier payload is not an abort
        // command. The authenticated receiver test uses a durable command.
        let reply = hex("504149430100593b4b91827a69551f935e63b1e87ee9efc4d801dcc5076c304073c09fb222ff04000000050000000000000004000000080706050403020101000000a5");
        let body = command::BorrowedRequest {
            node_id: NodeId::new(4),
            epoch: ClusterEpoch::new(5).unwrap(),
            pg_id: PgId::new(4),
            checksum: 0x0102030405060708,
            command: &[0xa5],
        };
        assert_eq!(encode_response(&request, body).unwrap(), reply);
        assert_eq!(decode_response(&request, &reply).unwrap().command, [0xa5]);
        let mut envelope = hex("000043000000");
        envelope.extend_from_slice(&reply);
        assert_eq!(encode_storage_rpc_success_response(&reply), envelope);
        for (head, payload) in [
            ("180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000c900ed020000f6efd24ab2831cfd", request.as_slice()),
            ("180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000c900490000004cea428afe28c549", envelope.as_slice()),
        ] {
            let mut literal = hex(head);
            literal.extend_from_slice(payload);
            assert_eq!(encode_storage_rpc_frame(17, kind, payload).unwrap(), literal);
            assert_eq!(decode_storage_rpc_frame(&literal).unwrap().payload, payload);
        }
        for len in 0..reply.len() {
            assert!(decode_response(&request, &reply[..len]).is_err());
        }
        let mut trailing = reply.clone();
        trailing.push(0);
        assert!(decode_response(&request, &trailing).is_err());
        for offset in [0, 4, 6, 38, 42, 50] {
            let mut crossed = reply.clone();
            crossed[offset] ^= 1;
            assert!(decode_response(&request, &crossed).is_err());
        }
        let mut changed = complete_stream_put_snapshot::decode_request(&request).unwrap();
        changed.window.route.deadline.portable_wall_valid_until_ms += 1;
        let crossed = complete_stream_put_snapshot::encode_request(&changed).unwrap();
        assert!(decode_response(crossed.bytes(), &reply).is_err());
        for extra in [0, 1] {
            let frame = encode_storage_rpc_frame(
                17,
                kind,
                &vec![0; complete_stream_put_snapshot::MAX_REQUEST_BYTES + extra],
            )
            .unwrap();
            assert_eq!(
                validate_storage_rpc_request_frame_payload_limit(
                    &decode_storage_rpc_frame(&frame).unwrap()
                )
                .is_ok(),
                extra == 0
            );
        }
    }
}
