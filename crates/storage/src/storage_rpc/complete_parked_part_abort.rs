// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Kind 202 uses the existing UploadPart snapshot request grammar. The
//! confirmation is domain-distinct from PUT abort and binds the exact request.
use super::*;
use complete_applied as command;
use complete_parked_put_abort::{decode_bound_response, encode_bound_response};

fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope(
        "parked UploadPart abort installation confirmation",
    )
}

fn require_route(
    request: &[u8],
    reply: &command::BorrowedRequest<'_>,
) -> Result<(), StorageRpcPayloadError> {
    let route = complete_stream_part_snapshot::decode_request(request)?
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
    encode_bound_response(b"TAIC", request, reply)
}

pub(crate) fn decode_response<'a>(
    request: &[u8],
    bytes: &'a [u8],
) -> Result<command::BorrowedRequest<'a>, StorageRpcPayloadError> {
    let reply = decode_bound_response(b"TAIC", request, bytes, invalid)?;
    require_route(request, &reply)?;
    Ok(reply)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::frozen_hex_fixture as hex;

    #[test]
    fn complete_parked_part_abort_v1_frozen_frames_and_binding() {
        let kind = StorageRpcMessageKind::StagingParkedPartAbortInstall;
        assert_eq!(kind as u16, 202);
        assert_eq!(StorageRpcMessageKind::from_u16(202).unwrap(), kind);
        let request = hex(include_str!(
            "testdata/stream_part_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex"
        ));
        let reply = hex("5441494301006e4fdf1df2d52e84597de863258910aa48c14cbbf315e142403fe1f846a4595704000000050000000000000004000000080706050403020101000000a5");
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
            ("180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000ca00ef050000e4f476715b4e8908", request.as_slice()),
            ("180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000ca004900000077288df7a3fbaf57", envelope.as_slice()),
        ] {
            let mut literal = hex(head);
            literal.extend_from_slice(payload);
            assert_eq!(encode_storage_rpc_frame(17, kind, payload).unwrap(), literal);
            assert_eq!(decode_storage_rpc_frame(&literal).unwrap().payload, payload);
        }
        let mut put_magic = reply.clone();
        put_magic[..4].copy_from_slice(b"PAIC");
        assert!(decode_response(&request, &put_magic).is_err());
        let mut crossed = complete_stream_part_snapshot::decode_request(&request).unwrap();
        crossed.window.route.deadline.portable_wall_valid_until_ms += 1;
        let crossed = complete_stream_part_snapshot::encode_request(&crossed).unwrap();
        assert!(decode_response(crossed.bytes(), &reply).is_err());
        for (offset, value) in [(38, 5), (42, 6), (50, 5)] {
            let mut crossed = reply.clone();
            crossed[offset] = value;
            assert!(decode_response(&request, &crossed).is_err());
        }
        for extra in [0, 1] {
            let frame = encode_storage_rpc_frame(
                17,
                kind,
                &vec![0; complete_stream_part_snapshot::MAX_REQUEST_BYTES + extra],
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
