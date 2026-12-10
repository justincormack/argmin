// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Terminal ledger shared by the ordinary-format candidate and the frozen
//! CPTX experiment. Neither candidate grants a production install yet.

use super::super::codec::{put_receipt, Reader};
use super::*;

const LEDGER_MAGIC: &[u8; 4] = b"CPTL";
#[cfg(test)]
const SNAPSHOT_MAGIC: &[u8; 4] = b"CPTX";
const VERSION: u16 = 1;
const FLOOR_LEN: usize = 4 + 8;
const RECEIPT_LEN: usize = 4 + 4 + 2 * 56 + 26 + 2 * 32;

#[cfg(test)]
impl PeeringCompletionTrial {
    pub(crate) fn encode_candidate_snapshot(&self) -> Result<Vec<u8>, ControlPlaneError> {
        self.ledger.validate_snapshot_bindings(&self.snapshot)?;
        let base = crate::control_plane_command::encode_cptx_historical_snapshot(&self.snapshot)?;
        let terminal = self.encode_terminal_ledger()?;
        seal(&base, &terminal)
    }

    pub(crate) fn restore_candidate_snapshot(bytes: &[u8]) -> Result<Self, ControlPlaneError> {
        let (base, terminal) = open(bytes)?;
        let snapshot = crate::control_plane_command::decode_cptx_historical_snapshot(base)?;
        let ledger = PeeringTerminalLedger::decode(&snapshot, terminal)?;
        Ok(Self { snapshot, ledger })
    }

    pub(crate) fn encode_v36_trial(&self) -> Result<Vec<u8>, ControlPlaneError> {
        let mut projected = self.snapshot.clone();
        projected.peering_terminal_retirements = self.ledger.clone();
        crate::control_plane_command::encode_control_plane_snapshot(&projected)
    }

    pub(crate) fn restore_v36_trial(bytes: &[u8]) -> Result<Self, ControlPlaneError> {
        let mut snapshot = crate::control_plane_command::decode_control_plane_snapshot(bytes)?;
        let ledger = std::mem::take(&mut snapshot.peering_terminal_retirements);
        Ok(Self { snapshot, ledger })
    }

    pub(super) fn encode_terminal_ledger(&self) -> Result<Vec<u8>, ControlPlaneError> {
        self.ledger.encode()
    }
}

impl PeeringTerminalLedger {
    pub(crate) fn validate_snapshot_bindings(
        &self,
        snapshot: &ClusterControlSnapshot,
    ) -> Result<(), ControlPlaneError> {
        if self.is_empty() {
            return Ok(());
        }
        for (&pg, live) in &snapshot.peering_retirement_acknowledgements.0 {
            if self
                .retired_source_epochs
                .get(&pg)
                .is_some_and(|&floor| live.identity.source.pending().cluster_epoch() <= floor)
            {
                return Err(rejected(
                    "live Peering retirement authorization crosses terminal floor",
                ));
            }
        }
        for (&node, record) in &snapshot.nodes {
            for (&pg, observation) in &record.pg_observations {
                if let Some(pending) = observation.pending_metadata_command() {
                    self.check_pending(pg, node, pending).map_err(rejected)?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn max_encoded_bytes(pg_count: usize, node_count: usize) -> usize {
        14usize.saturating_add(
            pg_count
                .saturating_mul(FLOOR_LEN.saturating_add(node_count.saturating_mul(RECEIPT_LEN))),
        )
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, ControlPlaneError> {
        let mut out = header(LEDGER_MAGIC);
        put_len(&mut out, self.retired_source_epochs.len())?;
        put_len(&mut out, self.terminal.len())?;
        for (&pg, &epoch) in &self.retired_source_epochs {
            out.extend_from_slice(&pg.get().to_be_bytes());
            out.extend_from_slice(&epoch.get().to_be_bytes());
        }
        for record in self.terminal.values() {
            put_receipt(&mut out, record.receipt);
            out.extend_from_slice(&record.prune_sha256);
            out.extend_from_slice(&record.completion_sha256);
        }
        Ok(out)
    }

    pub(crate) fn decode(
        snapshot: &ClusterControlSnapshot,
        bytes: &[u8],
    ) -> Result<Self, ControlPlaneError> {
        let mut input = Reader::header(bytes, LEDGER_MAGIC, VERSION).map_err(rejected)?;
        let floor_count = read_len(&mut input)?;
        let receipt_count = read_len(&mut input)?;
        let expected = floor_count.checked_mul(FLOOR_LEN).and_then(|floors| {
            receipt_count
                .checked_mul(RECEIPT_LEN)
                .and_then(|receipts| floors.checked_add(receipts))
        });
        if floor_count > snapshot.pgs.len()
            || receipt_count > floor_count.saturating_mul(snapshot.nodes.len())
            || expected != Some(input.0.len())
        {
            return Err(rejected("terminal Peering ledger row count or length"));
        }
        let mut retired_source_epochs = BTreeMap::new();
        for _ in 0..floor_count {
            let pg = PgId::new(input.u32().map_err(rejected)?);
            let epoch = ClusterEpoch::new(input.u64().map_err(rejected)?)
                .ok_or_else(|| rejected("zero terminal Peering floor"))?;
            if retired_source_epochs
                .last_key_value()
                .is_some_and(|(&last, _)| pg <= last)
                || !snapshot.pgs.contains_key(&pg)
                || epoch >= snapshot.cluster_epoch()
            {
                return Err(rejected("terminal Peering floor order or subject"));
            }
            retired_source_epochs.insert(pg, epoch);
        }
        let mut terminal = BTreeMap::new();
        let mut retired_sources = BTreeSet::new();
        for _ in 0..receipt_count {
            let receipt = input.receipt().map_err(rejected)?;
            let reporter = receipt.source.reporting_node_id();
            let key = (receipt.pg, reporter);
            let source_epoch = receipt.source.pending().cluster_epoch();
            if terminal
                .last_key_value()
                .is_some_and(|(&last, _)| key <= last)
                || !snapshot.nodes.contains_key(&reporter)
                || retired_source_epochs
                    .get(&receipt.pg)
                    .is_none_or(|&floor| source_epoch > floor)
                || receipt.successor.cluster_epoch() > snapshot.cluster_epoch()
                || !retired_sources.insert((receipt.pg, source_epoch))
            {
                return Err(rejected("terminal Peering receipt order or subject"));
            }
            terminal.insert(
                key,
                TerminalReceipt {
                    receipt,
                    prune_sha256: input.take().map_err(rejected)?,
                    completion_sha256: input.take().map_err(rejected)?,
                },
            );
        }
        let ledger = Self {
            terminal,
            retired_source_epochs,
        };
        ledger.validate_snapshot_bindings(snapshot)?;
        Ok(ledger)
    }
}

fn header(magic: &[u8; 4]) -> Vec<u8> {
    let mut out = magic.to_vec();
    out.extend_from_slice(&VERSION.to_be_bytes());
    out
}

fn put_len(out: &mut Vec<u8>, len: usize) -> Result<(), ControlPlaneError> {
    let len = u32::try_from(len).map_err(|_| rejected("terminal Peering carrier length"))?;
    out.extend_from_slice(&len.to_be_bytes());
    Ok(())
}

fn read_len(input: &mut Reader<'_>) -> Result<usize, ControlPlaneError> {
    let len = input.u32().map_err(rejected)?;
    usize::try_from(len).map_err(|_| rejected("terminal Peering carrier length"))
}

#[cfg(test)]
pub(super) fn seal(base: &[u8], terminal: &[u8]) -> Result<Vec<u8>, ControlPlaneError> {
    let mut out = header(SNAPSHOT_MAGIC);
    put_len(&mut out, base.len())?;
    put_len(&mut out, terminal.len())?;
    out.extend_from_slice(base);
    out.extend_from_slice(terminal);
    out.extend_from_slice(&checksum::sha256::digest(&out));
    Ok(out)
}

#[cfg(test)]
pub(super) fn open(bytes: &[u8]) -> Result<(&[u8], &[u8]), ControlPlaneError> {
    let (body, digest) = bytes
        .split_last_chunk::<32>()
        .ok_or_else(|| rejected("truncated terminal Peering snapshot checksum"))?;
    let mut input = Reader::header(body, SNAPSHOT_MAGIC, VERSION).map_err(rejected)?;
    let base_len = read_len(&mut input)?;
    let terminal_len = read_len(&mut input)?;
    if base_len.checked_add(terminal_len) != Some(input.0.len()) {
        return Err(rejected("terminal Peering snapshot length"));
    }
    if checksum::sha256::digest(body) != *digest {
        return Err(rejected("terminal Peering snapshot checksum"));
    }
    Ok(input.0.split_at(base_len))
}
