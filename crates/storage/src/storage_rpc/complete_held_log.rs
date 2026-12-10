// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate retained-log read for a held primary or independent witness.
//! The replica-state opcode selects these exact-sized role-specific framings
//! only on complete-command test receivers.

use super::complete_settled_prefix as route;
use super::*;
use std::time::Instant;

const REQUEST_BYTES: usize = 4 + route::REQUEST_BYTES + 16;
const _: () = assert!(REQUEST_BYTES <= complete_stream_file_primary::MAX_REQUEST_BYTES);
const _: () = assert!(
    REQUEST_BYTES + complete_log_range::MAX_RESPONSE_BYTES + 6 <= STORAGE_RPC_MAX_PAYLOAD_LEN
);

#[derive(Clone, Copy)]
pub(crate) struct Request {
    pub(crate) route: route::Request,
    pub(crate) first: MetadataCommandLogIndex,
    pub(crate) last: MetadataCommandLogIndex,
}

impl Request {
    pub(crate) fn bind_deadline(&mut self, local: Instant) -> Instant {
        let original = self.route.deadline.local_deadline();
        if local < original {
            let cutoff = &mut self.route.deadline.portable_wall_valid_until_ms;
            *cutoff = (*cutoff)
                .min(StorageRpcOperationDeadline::from_instant(local).portable_wall_valid_until_ms);
        }
        local
            .min(original)
            .min(self.route.deadline.local_deadline())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reader {
    Primary,
    Witness,
}

impl Reader {
    fn magic(self) -> &'static [u8; 4] {
        match self {
            Self::Primary => b"PLRG",
            Self::Witness => b"WLRG",
        }
    }
}

#[cfg(any(test, feature = "test-hooks"))]
pub(crate) fn reader(bytes: &[u8]) -> Option<Reader> {
    [Reader::Primary, Reader::Witness]
        .into_iter()
        .find(|role| bytes.len() == REQUEST_BYTES && bytes.starts_with(role.magic()))
}

pub(crate) fn encode_request(request: Request) -> Vec<u8> {
    encode_request_for(Reader::Primary, request)
}

pub(crate) fn encode_request_for(role: Reader, request: Request) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(REQUEST_BYTES);
    bytes.extend_from_slice(role.magic());
    bytes.extend_from_slice(&route::encode_request(request.route));
    put_u64(&mut bytes, request.first.get());
    put_u64(&mut bytes, request.last.get());
    bytes
}

#[cfg(any(test, feature = "test-hooks"))]
pub(crate) fn decode_request_for(
    role: Reader,
    bytes: &[u8],
) -> Result<Request, StorageRpcPayloadError> {
    if reader(bytes) != Some(role) {
        return Err(StorageRpcPayloadError::InvalidResponseEnvelope(
            "held primary log request framing",
        ));
    }
    let mut input = StorageRpcDecoder::new(&bytes[4..]);
    let route = route::decode_request(input.read_exact(route::REQUEST_BYTES)?)?;
    let mut index = || {
        MetadataCommandLogIndex::new(input.read_u64()?).ok_or(
            StorageRpcPayloadError::InvalidResponseEnvelope("held primary log zero position"),
        )
    };
    let first = index()?;
    let last = index()?;
    input.finish()?;
    Ok(Request { route, first, last })
}

pub(crate) fn encode_response_for(role: Reader, request: Request, page: &[u8]) -> Vec<u8> {
    let mut bytes = encode_request_for(role, request);
    bytes.extend_from_slice(page);
    bytes
}

pub(crate) fn decode_response(
    request: Request,
    bytes: &[u8],
) -> Result<&[u8], StorageRpcPayloadError> {
    decode_response_for(Reader::Primary, request, bytes)
}

pub(crate) fn decode_response_for(
    role: Reader,
    request: Request,
    bytes: &[u8],
) -> Result<&[u8], StorageRpcPayloadError> {
    let expected = encode_request_for(role, request);
    bytes
        .strip_prefix(expected.as_slice())
        .ok_or(StorageRpcPayloadError::InvalidResponseEnvelope(
            "held primary log response request binding",
        ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staging_complete_log_held_primary_v1_request_and_response_prefix_are_frozen() {
        let request = Request {
            route: route::Request {
                node: NodeId::new(4),
                epoch: ClusterEpoch::new(5).unwrap(),
                pg: PgId::new(7),
                deadline: StorageRpcOperationDeadline {
                    portable_wall_valid_until_ms: 0x1020,
                },
                topology: [0x5a; 32],
            },
            first: MetadataCommandLogIndex::new(11).unwrap(),
            last: MetadataCommandLogIndex::new(13).unwrap(),
        };
        let literal = crate::tests::frozen_hex_fixture(concat!(
            "504c5247",
            "0100201000000000000004000000050000000000000007000000",
            "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a",
            "0b000000000000000d00000000000000",
        ));
        assert_eq!(encode_request(request), literal);
        let decoded = decode_request_for(Reader::Primary, &literal).unwrap();
        assert_eq!(decoded.route, request.route);
        assert_eq!((decoded.first, decoded.last), (request.first, request.last));
        let reply = encode_response_for(Reader::Primary, request, &[0, 0, 0, 0]);
        assert_eq!(&reply[..literal.len()], literal);
        assert_eq!(decode_response(request, &reply).unwrap(), &[0, 0, 0, 0]);
        assert!(decode_request_for(Reader::Primary, &reply).is_err());
        assert!(decode_request_for(Reader::Primary, &literal[..literal.len() - 1]).is_err());
        let mut wrong = request;
        wrong.last = wrong.first;
        assert!(decode_response(wrong, &reply).is_err());

        let witness = encode_request_for(Reader::Witness, request);
        assert_eq!(&witness[..4], b"\x57\x4c\x52\x47");
        assert_eq!(&witness[4..], &literal[4..]);
        assert!(decode_request_for(Reader::Primary, &witness).is_err());
        let witness_reply = encode_response_for(Reader::Witness, request, &[0, 0, 0, 0]);
        assert!(decode_response(request, &witness_reply).is_err());
        assert!(decode_response_for(Reader::Witness, request, &reply).is_err());
        assert_eq!(
            decode_response_for(Reader::Witness, request, &witness_reply).unwrap(),
            &[0, 0, 0, 0]
        );
    }
}
