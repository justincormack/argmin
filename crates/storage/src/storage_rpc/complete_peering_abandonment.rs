// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! V1 Peering source preflight: nominated new route, expected old prefix
//! and exact source bytes. Its acknowledgement grants no effect authority.
use super::*;

const VERSION: u16 = 1;
const PREFIX_BYTES: usize = 34;
pub(crate) const MAX_REQUEST_BYTES: usize =
    2 + PREFIX_BYTES + complete_abandoned_part_prepare::MAX_REQUEST_BYTES;
pub(crate) const REPLY_BYTES: usize = 34;
const _: () = assert!(MAX_REQUEST_BYTES <= STORAGE_RPC_MAX_PAYLOAD_LEN);

pub(crate) struct Request<'a> {
    pub(crate) prefix: MetadataCommandReplicaState,
    pub(crate) source: complete_abandoned_part_prepare::Request<'a>,
}

fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope("Peering abandonment preflight")
}

impl Request<'_> {
    fn validate(&self) -> Result<(), StorageRpcPayloadError> {
        if self.prefix.cluster_epoch >= self.source.route.epoch
            || self.prefix.applied_log_index != self.source.source_index.get()
            || self.prefix.applied_log_hash.value() == 0
        {
            return Err(invalid());
        }
        Ok(())
    }

    pub(crate) fn encode(self) -> Result<Vec<u8>, StorageRpcPayloadError> {
        self.validate()?;
        let mut out = VERSION.to_le_bytes().to_vec();
        out.extend_from_slice(&encode_metadata_command_state_response(
            &StorageRpcMetadataCommandStateResponse { state: self.prefix },
        ));
        out.extend_from_slice(
            complete_abandoned_part_prepare::encode_request(self.source)?.bytes(),
        );
        Ok(out)
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Request<'_>, StorageRpcPayloadError> {
        if bytes.len() > MAX_REQUEST_BYTES {
            return Err(invalid());
        }
        let mut input = StorageRpcDecoder::new(bytes);
        if input.read_u16()? != VERSION {
            return Err(invalid());
        }
        let prefix = decode_metadata_command_state_response(input.read_exact(PREFIX_BYTES)?)?.state;
        let source = complete_abandoned_part_prepare::decode_request(
            input.read_exact(bytes.len() - 2 - PREFIX_BYTES)?,
        )?;
        input.finish()?;
        let request = Request { prefix, source };
        request.validate()?;
        Ok(request)
    }
}

pub(crate) fn confirmation(request: &[u8]) -> [u8; REPLY_BYTES] {
    let mut out = [0; REPLY_BYTES];
    out[..2].copy_from_slice(&VERSION.to_le_bytes());
    out[2..].copy_from_slice(&checksum::sha256::digest(request));
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata_command::MetadataCommandLogIndex;

    #[test]
    fn peering_abandonment_inspection_v1_frozen_frames_and_binding() {
        let kind = StorageRpcMessageKind::from_u16(205).unwrap();
        assert_eq!(
            kind,
            StorageRpcMessageKind::StagingPeeringAbandonmentInspect
        );
        let proof = crate::control_plane::PgMetadataProof::current(7, 23, 42);
        let route = complete_settled_prefix::Request {
            node: NodeId::new(4),
            pg: PgId::new(3),
            epoch: ClusterEpoch::new(6).unwrap(),
            deadline: StorageRpcOperationDeadline {
                portable_wall_valid_until_ms: 50_000,
            },
            topology: [0x22; 32],
        };
        let prefix = MetadataCommandReplicaState {
            cluster_epoch: ClusterEpoch::new(5).unwrap(),
            applied_log_index: proof.applied_log_index(),
            applied_log_hash: proof.applied_log_hash(),
            state_digest: proof.state_digest(),
        };
        let request = Request {
            prefix,
            source: complete_abandoned_part_prepare::Request {
                route,
                source_index: MetadataCommandLogIndex::new(7).unwrap(),
                source_checksum: 55,
                source: &[0xab, 0xcd, 0xef],
            },
        }
        .encode()
        .unwrap();
        let mut frozen = include_str!("testdata/peering_abandonment_inspection_rpc_v38_v1.hex")
            .lines()
            .map(crate::tests::frozen_hex_fixture);
        let request_frame = frozen.next().unwrap();
        let reply_frame = frozen.next().unwrap();
        assert!(frozen.next().is_none());
        assert_eq!(
            encode_storage_rpc_frame(17, kind, &request).unwrap(),
            request_frame
        );
        let frame = decode_storage_rpc_frame(&request_frame).unwrap();
        validate_storage_rpc_request_frame_payload_limit(&frame).unwrap();
        let decoded = Request::decode(&frame.payload).unwrap();
        assert_eq!(decoded.prefix, prefix);
        assert_eq!(decoded.source.route, route);
        assert_eq!(decoded.source.source, [0xab, 0xcd, 0xef]);
        let reply = confirmation(&frame.payload);
        assert_eq!(
            encode_storage_rpc_frame(17, kind, &encode_storage_rpc_success_response(&reply))
                .unwrap(),
            reply_frame
        );
        let decoded_reply = decode_storage_rpc_frame(&reply_frame).unwrap();
        assert_eq!(
            decode_storage_rpc_response_payload(&decoded_reply.payload)
                .unwrap()
                .unwrap(),
            reply
        );
        for end in 0..request.len() {
            assert!(Request::decode(&request[..end]).is_err());
        }
        let mut crossed = request.clone();
        crossed[2] = 6; // Equal source/destination epoch.
        assert!(Request::decode(&crossed).is_err());
        let mut crossed = request.clone();
        crossed[10] = 8; // Prefix/source index mismatch.
        assert!(Request::decode(&crossed).is_err());
        let mut crossed = request.clone();
        crossed[0] = 2;
        assert!(Request::decode(&crossed).is_err());
        let mut crossed = request;
        *crossed.last_mut().unwrap() ^= 1;
        assert_ne!(confirmation(&crossed), reply);
        crossed.push(0);
        assert!(Request::decode(&crossed).is_err());
    }
}
