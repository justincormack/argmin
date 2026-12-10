// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Inner acknowledgement payloads. Authentication and dispatch are owned
//! by the control-plane RPC; these payloads confer no mutation authority.

use super::*;

const QUERY_MAGIC: &[u8; 4] = b"PTCQ";
const CONFIRMATION_MAGIC: &[u8; 4] = b"PTCR";
const VERSION: u16 = 1;
const QUERY_BYTES: usize = 184;
const COMPLETION_QUERY_BYTES: usize = QUERY_BYTES + 32;
const CONFIRMATION_BYTES: usize = 38;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Purpose {
    Acknowledgement,
    MarkerDeletion,
    MarkerCompletion([u8; 32]),
}

impl Purpose {
    fn version(self) -> u16 {
        match self {
            Self::Acknowledgement => VERSION,
            Self::MarkerDeletion => 2,
            Self::MarkerCompletion(_) => 3,
        }
    }
}

pub(crate) struct Query {
    pub(crate) receipt: PeeringRetirementReceiptQuery,
    pub(crate) purpose: Purpose,
    attempt: [u8; 16],
    incarnation: u64,
    pub(crate) not_after_ms: u64,
}

impl Query {
    pub(crate) fn begin(
        purpose: Purpose,
        receipt: PeeringRetirementReceiptQuery,
        principal: &ControlPlaneAuthPrincipal,
        now_ms: u64,
        not_after_ms: u64,
    ) -> Result<Self, ControlPlaneError> {
        let ControlPlaneAuthPrincipal::StorageNode { incarnation, .. } = *principal else {
            return Err(protocol("retirement lookup requires a storage credential"));
        };
        let mut attempt = [0; 16];
        argmin_crypto::random::fill(&mut attempt)
            .map_err(|_| protocol("could not generate retirement attempt identity"))?;
        let query = Self {
            purpose,
            receipt,
            attempt,
            incarnation,
            not_after_ms: not_after_ms
                .min(now_ms.saturating_add(CONTROL_PLANE_RPC_READ_AUTH_REPLAY_WINDOW_MS)),
        };
        Self::decode(&query.encode())?;
        query.require_reporter(principal)?;
        query.require_live(now_ms)?;
        Ok(query)
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(QUERY_BYTES);
        put_header(&mut bytes, QUERY_MAGIC, self.purpose.version());
        bytes.extend_from_slice(&self.attempt);
        bytes.extend_from_slice(&self.incarnation.to_be_bytes());
        bytes.extend_from_slice(&self.not_after_ms.to_be_bytes());
        put_receipt(&mut bytes, self.receipt);
        if let Purpose::MarkerCompletion(digest) = self.purpose {
            bytes.extend_from_slice(&digest);
        }
        bytes
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, ControlPlaneError> {
        let decode = || {
            if bytes.len() < 6 {
                return Err(invalid("receipt query length"));
            }
            let version = u16::from_be_bytes(bytes[4..6].try_into().expect("fixed version bytes"));
            let expected_len = match version {
                VERSION => QUERY_BYTES,
                2 => QUERY_BYTES,
                3 => COMPLETION_QUERY_BYTES,
                _ => return Err(invalid("version")),
            };
            if bytes.len() != expected_len {
                return Err(invalid("receipt query length"));
            }
            let mut reader = Reader::header(bytes, QUERY_MAGIC, version)?;
            let attempt = reader.take()?;
            let incarnation = reader.u64()?;
            let not_after_ms = reader.u64()?;
            let receipt = reader.receipt()?;
            let purpose = match version {
                VERSION => Purpose::Acknowledgement,
                2 => Purpose::MarkerDeletion,
                3 => Purpose::MarkerCompletion(reader.take()?),
                _ => unreachable!("validated lookup version"),
            };
            if attempt == [0; 16] || incarnation == 0 || not_after_ms == 0 {
                return Err(invalid("receipt query fields"));
            }
            Ok(Self {
                receipt,
                purpose,
                attempt,
                incarnation,
                not_after_ms,
            })
        };
        decode().map_err(|error| ControlPlaneError::rpc_protocol(error.to_string()))
    }

    pub(crate) fn confirmation(&self) -> Vec<u8> {
        assert_eq!(self.purpose, Purpose::Acknowledgement);
        self.confirmation_prefix()
    }

    fn confirmation_prefix(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(CONFIRMATION_BYTES);
        put_header(&mut bytes, CONFIRMATION_MAGIC, self.purpose.version());
        bytes.extend_from_slice(&checksum::sha256::digest(&self.encode()));
        bytes
    }

    pub(crate) fn require_reply(&self, bytes: &[u8]) -> Result<(), ControlPlaneError> {
        if self.purpose != Purpose::Acknowledgement || bytes != self.confirmation() {
            return Err(protocol("retirement confirmation does not match request"));
        }
        Ok(())
    }

    pub(crate) fn marker_completion_confirmation(&self) -> Vec<u8> {
        assert!(matches!(self.purpose, Purpose::MarkerCompletion(_)));
        self.confirmation_prefix()
    }

    pub(crate) fn require_marker_completion_reply(
        &self,
        bytes: &[u8],
    ) -> Result<(), ControlPlaneError> {
        if !matches!(self.purpose, Purpose::MarkerCompletion(_))
            || bytes != self.confirmation_prefix()
        {
            return Err(protocol(
                "marker completion confirmation does not match request",
            ));
        }
        Ok(())
    }

    pub(crate) fn marker_deletion_confirmation(&self, prune_sha256: [u8; 32]) -> Vec<u8> {
        assert_eq!(self.purpose, Purpose::MarkerDeletion);
        let mut bytes = self.confirmation_prefix();
        bytes.extend_from_slice(&prune_sha256);
        bytes
    }

    pub(crate) fn require_marker_deletion_reply(
        &self,
        bytes: &[u8],
    ) -> Result<[u8; 32], ControlPlaneError> {
        if self.purpose != Purpose::MarkerDeletion || bytes.len() != CONFIRMATION_BYTES + 32 {
            return Err(protocol("marker deletion confirmation length or purpose"));
        }
        let (prefix, digest) = bytes.split_at(CONFIRMATION_BYTES);
        if prefix != self.confirmation_prefix() {
            return Err(protocol(
                "marker deletion confirmation does not match request",
            ));
        }
        Ok(digest.try_into().expect("fixed prune SHA-256 length"))
    }

    pub(crate) fn require_reporter(
        &self,
        principal: &ControlPlaneAuthPrincipal,
    ) -> Result<(), ControlPlaneError> {
        if *principal
            != (ControlPlaneAuthPrincipal::StorageNode {
                node_id: self.receipt.source.reporting_node_id(),
                incarnation: self.incarnation,
            })
        {
            return Err(protocol("retirement query does not match storage reporter"));
        }
        Ok(())
    }

    pub(crate) fn require_live(&self, now_ms: u64) -> Result<(), ControlPlaneError> {
        if now_ms >= self.not_after_ms {
            return Err(protocol("retirement acknowledgement exchange expired"));
        }
        Ok(())
    }
}

fn protocol(reason: &str) -> ControlPlaneError {
    ControlPlaneError::rpc_protocol(reason.to_owned())
}

#[cfg(test)]
pub(crate) fn fixture_query() -> Vec<u8> {
    crate::tests::frozen_hex_fixture(concat!(
        "5054435100011111111111111111111111111111111100000000000000010000000000002904",
        "000000030000000400000000000000050000000000000007000000000000002a",
        "9393939393939393939393939393939393939393939393939393939393939393",
        "000000000000000600000000000000010000000000000037",
        "b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7",
        "000000000000000101d57fd74c1443e1330a000000000000002a",
    ))
}

#[cfg(test)]
pub(crate) fn fixture_reply() -> Vec<u8> {
    crate::tests::frozen_hex_fixture(concat!(
        "505443520001",
        "9917c4263f4d8a571aefe1171d61031f319428e1c5681f4f8af38f025273941a",
    ))
}

#[cfg(test)]
pub(crate) fn marker_deletion_fixture() -> (Vec<u8>, Vec<u8>) {
    let mut fixtures = include_str!("../testdata/peering_marker_deletion_lookup_payload_v2.hex")
        .lines()
        .map(crate::tests::frozen_hex_fixture);
    let pair = (fixtures.next().unwrap(), fixtures.next().unwrap());
    assert!(fixtures.next().is_none());
    pair
}

#[cfg(test)]
pub(crate) fn marker_completion_fixture() -> (Vec<u8>, Vec<u8>) {
    let mut fixtures = include_str!("../testdata/peering_marker_completion_lookup_payload_v3.hex")
        .lines()
        .map(crate::tests::frozen_hex_fixture);
    let pair = (fixtures.next().unwrap(), fixtures.next().unwrap());
    assert!(fixtures.next().is_none());
    pair
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marker_deletion_lookup_v2_binds_purpose_attempt_and_prune() {
        let (request, reply) = marker_deletion_fixture();
        let query = Query::decode(&request).unwrap();
        assert_eq!(query.purpose, Purpose::MarkerDeletion);
        let exact = crate::tests::frozen_hex_fixture(include_str!(
            "../testdata/peering_retirement_prune_input_v1.hex"
        ));
        let digest = checksum::sha256::digest(&exact);
        assert_eq!(query.encode(), request);
        assert_eq!(query.marker_deletion_confirmation(digest), reply);
        assert_eq!(query.require_marker_deletion_reply(&reply).unwrap(), digest);
        let ack = Query::decode(&fixture_query()).unwrap();
        assert!(ack.require_reply(&reply).is_err());
        assert!(ack.require_marker_deletion_reply(&reply).is_err());
        assert!(query
            .require_marker_deletion_reply(&fixture_reply())
            .is_err());
        for end in 0..request.len() {
            assert!(Query::decode(&request[..end]).is_err());
        }
        for end in 0..reply.len() {
            assert!(query.require_marker_deletion_reply(&reply[..end]).is_err());
        }
        for offset in [6, 29, 36, 98] {
            let mut crossed = request.clone();
            crossed[offset] ^= if offset == 29 { 2 } else { 1 };
            assert!(Query::decode(&crossed)
                .unwrap()
                .require_marker_deletion_reply(&reply)
                .is_err());
        }
    }

    #[test]
    fn peering_retirement_acknowledgement_exchange_v1_bytes() {
        let frozen = fixture_query();
        let reply = fixture_reply();
        let query = Query::decode(&frozen).unwrap();
        assert_eq!(query.receipt.pg, PgId::new(3));
        assert_eq!(query.receipt.source.reporting_node_id(), NodeId::new(4));
        assert_eq!(query.receipt.source.pending().command_sha256(), [0x93; 32]);
        assert_eq!(query.receipt.successor.command_sha256(), [0xb7; 32]);
        assert_eq!(query.attempt, [0x11; 16]);
        assert_eq!(query.incarnation, 1);
        assert_eq!(query.not_after_ms, 10_500);
        assert_eq!(query.encode(), frozen);
        assert_eq!(query.confirmation(), reply);
        for len in 0..frozen.len() {
            assert!(Query::decode(&frozen[..len]).is_err());
        }
        let mut trailing = frozen.clone();
        trailing.push(0);
        assert!(Query::decode(&trailing).is_err());
        let mut wrong_version = frozen;
        wrong_version[5] = 4;
        assert!(Query::decode(&wrong_version).is_err());
        assert!(query.require_live(10_499).is_ok());
        assert!(query.require_live(10_500).is_err());
        assert!(query
            .require_reporter(&ControlPlaneAuthPrincipal::StorageNode {
                node_id: NodeId::new(4),
                incarnation: 2,
            })
            .is_err());
    }
}
#[test]
fn marker_completion_lookup_v3_binds_attempt_subject_and_prune_digest() {
    let (request, reply) = marker_completion_fixture();
    let query = Query::decode(&request).unwrap();
    assert_eq!(query.purpose, Purpose::MarkerCompletion([0x5a; 32]));
    assert_eq!(query.encode(), request);
    assert_eq!(query.marker_completion_confirmation(), reply);
    query.require_marker_completion_reply(&reply).unwrap();
    assert!(query.require_reply(&reply).is_err());
    assert!(query.require_marker_deletion_reply(&reply).is_err());
    let (v2_request, v2_reply) = marker_deletion_fixture();
    assert!(Query::decode(&v2_request)
        .unwrap()
        .require_marker_completion_reply(&reply)
        .is_err());
    assert!(query.require_marker_completion_reply(&v2_reply).is_err());
    for offset in [6, 29, 36, 98, QUERY_BYTES] {
        let mut crossed = request.clone();
        crossed[offset] ^= if offset == 29 { 2 } else { 1 };
        assert!(Query::decode(&crossed)
            .unwrap()
            .require_marker_completion_reply(&reply)
            .is_err());
    }
    for end in 0..request.len() {
        assert!(Query::decode(&request[..end]).is_err());
    }
    for end in 0..reply.len() {
        assert!(query
            .require_marker_completion_reply(&reply[..end])
            .is_err());
    }
    let mut downgraded = request;
    downgraded[5] = 2;
    assert!(Query::decode(&downgraded).is_err());
}
