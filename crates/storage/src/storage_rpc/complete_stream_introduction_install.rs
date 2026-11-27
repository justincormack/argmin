// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Fixed-size lookup of an already parked preparation, never command minting.
//! No renewed deadline or independently supplied command is accepted.
use super::*;
const MAGIC: &[u8; 4] = b"SIIQ";
const REPLY: &[u8; 4] = b"SIIC";
const VERSION: u16 = 1;
#[cfg(test)]
#[path = "complete_stream_introduction_install_tests.rs"]
mod tests;
pub(crate) const REQUEST_BYTES: usize = 86;
pub(crate) const CONFIRMATION_BYTES: usize = 38;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Request {
    pub(crate) node: NodeId,
    pub(crate) pg: PgId,
    pub(crate) epoch: ClusterEpoch,
    pub(crate) preparation: [u8; 32],
    pub(crate) response: [u8; 32],
}
pub(crate) fn encode(request: Request) -> Vec<u8> {
    let mut bytes = MAGIC.to_vec();
    put_u16(&mut bytes, VERSION);
    put_u32(&mut bytes, request.node.as_u32());
    put_u32(&mut bytes, request.pg.get());
    put_u64(&mut bytes, request.epoch.get());
    bytes.extend_from_slice(&request.preparation);
    bytes.extend_from_slice(&request.response);
    bytes
}
pub(crate) fn decode(bytes: &[u8]) -> Result<Request, StorageRpcPayloadError> {
    if bytes.len() != REQUEST_BYTES {
        return Err(invalid());
    }
    let mut input = StorageRpcDecoder::new(bytes);
    if input.read_exact(4)? != MAGIC || input.read_u16()? != VERSION {
        return Err(invalid());
    }
    let request = Request {
        node: NodeId::new(input.read_u32()?),
        pg: PgId::new(input.read_u32()?),
        epoch: ClusterEpoch::new(input.read_u64()?).ok_or_else(invalid)?,
        preparation: input.read_exact(32)?.try_into().unwrap(),
        response: input.read_exact(32)?.try_into().unwrap(),
    };
    input.finish()?;
    Ok(request)
}
fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope("stream introduction installation")
}
pub(crate) fn confirmation(request: Request) -> Vec<u8> {
    let mut bytes = REPLY.to_vec();
    put_u16(&mut bytes, VERSION);
    bytes.extend_from_slice(&complete_stream_allocation::digest(&encode(request)));
    bytes
}
pub(crate) fn require_confirmation(
    request: Request,
    reply: &[u8],
) -> Result<(), StorageRpcPayloadError> {
    if reply.len() != CONFIRMATION_BYTES || reply != confirmation(request) {
        return Err(invalid());
    }
    Ok(())
}
