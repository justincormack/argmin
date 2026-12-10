// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Inner carriers for the V35 state ledger and V23 replicated commands.
//! These bytes are not a proposal API; only an authenticated read mints a new
//! command. The enclosing durable formats supply integrity.

use super::*;
use crate::control_plane_command::{
    append_candidate_peering_metadata_proof, decode_candidate_peering_metadata_proof,
};
use crate::metadata_command::{metadata_command_log_hash, MetadataCommandLogIndex};

const COMMAND_VERSION: u16 = 1;
const LEDGER_VERSION: u16 = 2;
const PHASE_LEDGER_VERSION: u16 = 4;
const PHASE_LEDGER_ROW_SUFFIX: usize = 1 + 32;
const COMMAND_MAGIC: &[u8; 4] = b"CPTA";
const LEDGER_MAGIC: &[u8; 4] = b"CPTS";
const HEADER_LEN: usize = 6;
const IDENTITY_LEN: usize = 4 + 4 + 2 * 56 + 26 + 8 + 32;
const LEDGER_ROW_LEN: usize = IDENTITY_LEN + 32;
const COMMAND_LEN: usize = HEADER_LEN + IDENTITY_LEN + 24;
const PRUNE_MAGIC: &[u8; 4] = b"CPTP";
const PRUNE_VERSION: u16 = 1;
const PRUNE_LEN: usize = HEADER_LEN + (IDENTITY_LEN - 8 - 32) + 32 + 5 * 8 + 32;

#[derive(Debug, thiserror::Error)]
pub(crate) enum RetirementFormatError {
    #[error("invalid Peering retirement carrier: {0}")]
    Invalid(&'static str),
    #[error(transparent)]
    #[cfg(test)]
    Apply(#[from] PeeringAbandonmentDestinationError),
}

type FormatError = RetirementFormatError;

impl RecordedRetirement {
    pub(super) fn acknowledgement_sha256(&self) -> [u8; 32] {
        let mut bytes = b"argmin-peering-prune-acknowledgement-v1\0".to_vec();
        put_identity(&mut bytes, self.identity);
        bytes.extend_from_slice(&self.successor_order_sha256);
        checksum::sha256::digest(&bytes)
    }
}

impl PrunePeeringRetirement {
    pub(crate) fn encode(self) -> Vec<u8> {
        self.encode_bound(PRUNE_MAGIC, PRUNE_VERSION)
    }

    fn encode_bound(self, magic: &[u8; 4], version: u16) -> Vec<u8> {
        let mut out = Vec::with_capacity(PRUNE_LEN);
        put_header(&mut out, magic, version);
        put_receipt(&mut out, self.receipt);
        out.extend_from_slice(&self.acknowledgement_sha256);
        for value in [
            self.access_epoch.get(),
            self.authority.get(),
            self.reporter_incarnation,
            self.accepted_at_ms,
            self.valid_until_ms,
        ] {
            out.extend_from_slice(&value.to_be_bytes());
        }
        out.extend_from_slice(&self.endpoint_sha256);
        out
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, FormatError> {
        Self::decode_bound(bytes, PRUNE_MAGIC, PRUNE_VERSION)
    }

    fn decode_bound(bytes: &[u8], magic: &[u8; 4], version: u16) -> Result<Self, FormatError> {
        if bytes.len() != PRUNE_LEN {
            return Err(invalid("prune input length"));
        }
        let mut input = Reader::header(bytes, magic, version)?;
        let command = Self {
            receipt: input.receipt()?,
            acknowledgement_sha256: input.take()?,
            access_epoch: ClusterEpoch::new(input.u64()?)
                .ok_or_else(|| invalid("prune access epoch"))?,
            authority: AuthorityIncarnation::new(input.u64()?)
                .ok_or_else(|| invalid("prune authority"))?,
            reporter_incarnation: input.u64()?,
            accepted_at_ms: input.u64()?,
            valid_until_ms: input.u64()?,
            endpoint_sha256: input.take()?,
        };
        if command.access_epoch < command.receipt.successor.cluster_epoch()
            || command.reporter_incarnation == 0
            || command.accepted_at_ms == 0
            || command.accepted_at_ms >= command.valid_until_ms
        {
            return Err(invalid("prune admission binding"));
        }
        Ok(command)
    }
}

impl RetirePeeringMarkerAuthorization {
    pub(crate) fn encode(self) -> Vec<u8> {
        // Identical widths to CPTP, but binds the exact prune digest (not
        // the acknowledgement digest) and has a disjoint command grammar.
        PrunePeeringRetirement {
            receipt: self.receipt,
            acknowledgement_sha256: self.prune_sha256,
            access_epoch: self.access_epoch,
            authority: self.authority,
            reporter_incarnation: self.reporter_incarnation,
            endpoint_sha256: self.endpoint_sha256,
            accepted_at_ms: self.accepted_at_ms,
            valid_until_ms: self.valid_until_ms,
        }
        .encode_bound(b"CPTC", 1)
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, FormatError> {
        let bound = PrunePeeringRetirement::decode_bound(bytes, b"CPTC", 1)?;
        Ok(Self {
            receipt: bound.receipt,
            prune_sha256: bound.acknowledgement_sha256,
            access_epoch: bound.access_epoch,
            authority: bound.authority,
            reporter_incarnation: bound.reporter_incarnation,
            endpoint_sha256: bound.endpoint_sha256,
            accepted_at_ms: bound.accepted_at_ms,
            valid_until_ms: bound.valid_until_ms,
        })
    }
}

#[cfg(test)]
impl ClusterControlSnapshot {
    pub(crate) fn test_replay_peering_prune(
        &self,
        bytes: &[u8],
    ) -> Result<(Self, bool), ControlPlaneError> {
        PrunePeeringRetirement::decode(bytes)
            .and_then(|command| command.apply(self).map_err(Into::into))
            .map_err(|error| ControlPlaneError::PeeringRetirementRejected {
                reason: error.to_string(),
            })
    }
}

impl AcknowledgePeeringRetirement {
    pub(crate) fn encode_candidate_log_input(self) -> Vec<u8> {
        let mut out = Vec::with_capacity(COMMAND_LEN);
        put_header(&mut out, COMMAND_MAGIC, COMMAND_VERSION);
        put_identity(&mut out, self.identity);
        for value in [
            self.observed_at_ms,
            self.accepted_at_ms,
            self.valid_until_ms,
        ] {
            out.extend_from_slice(&value.to_be_bytes());
        }
        out
    }

    pub(crate) fn decode_log_input(bytes: &[u8]) -> Result<Self, FormatError> {
        decode_command(bytes)
    }
}

impl PeeringRetirementAcknowledgements {
    pub(crate) fn max_candidate_ledger_bytes(pg_count: usize) -> usize {
        pg_count
            .saturating_mul(LEDGER_ROW_LEN + PHASE_LEDGER_ROW_SUFFIX)
            .saturating_add(HEADER_LEN + 4)
    }

    pub(crate) fn encode_snapshot_ledger(&self) -> Result<Vec<u8>, FormatError> {
        self.encode_ledger(true)
    }

    pub(crate) fn decode_snapshot_ledger(
        snapshot: &ClusterControlSnapshot,
        bytes: &[u8],
    ) -> Result<Self, FormatError> {
        Self::decode_ledger(snapshot, bytes, true)
    }

    /// Replaying chosen log bytes always goes through deterministic apply.
    /// A decoder does not return a live, authority-minted proposal.
    #[cfg(test)]
    pub(crate) fn replay_candidate_log_input(
        &self,
        snapshot: &ClusterControlSnapshot,
        bytes: &[u8],
    ) -> Result<(ClusterControlSnapshot, Self, bool), FormatError> {
        self.apply(snapshot, decode_command(bytes)?)
            .map_err(Into::into)
    }

    #[cfg(test)]
    pub(crate) fn encode_candidate_ledger(&self) -> Result<Vec<u8>, FormatError> {
        self.encode_ledger(false)
    }

    fn encode_ledger(&self, phases: bool) -> Result<Vec<u8>, FormatError> {
        let count = u32::try_from(self.0.len()).map_err(|_| invalid("ledger row count"))?;
        let mut out = Vec::new();
        put_header(&mut out, LEDGER_MAGIC, ledger_version(phases));
        out.extend_from_slice(&count.to_be_bytes());
        for entry in self.0.values() {
            if !phases && !entry.is_acknowledged() {
                return Err(invalid(
                    "marker deletion authority requires a phased ledger",
                ));
            }
            put_identity(&mut out, entry.identity);
            out.extend_from_slice(&entry.successor_order_sha256);
            if phases {
                match entry.phase {
                    RetirementLedgerPhase::Acknowledged => {
                        out.push(1);
                        out.extend_from_slice(&[0; 32]);
                    }
                    RetirementLedgerPhase::MarkerDeletionAuthorized {
                        prune_command_sha256,
                    } => {
                        out.push(2);
                        out.extend_from_slice(&prune_command_sha256);
                    }
                }
            }
        }
        Ok(out)
    }

    #[cfg(test)]
    pub(crate) fn decode_candidate_ledger(
        snapshot: &ClusterControlSnapshot,
        bytes: &[u8],
    ) -> Result<Self, FormatError> {
        Self::decode_ledger(snapshot, bytes, false)
    }

    fn decode_ledger(
        snapshot: &ClusterControlSnapshot,
        bytes: &[u8],
        phases: bool,
    ) -> Result<Self, FormatError> {
        let mut input = Reader::header(bytes, LEDGER_MAGIC, ledger_version(phases))?;
        let count = input.u32()? as usize;
        let row_len = LEDGER_ROW_LEN + if phases { PHASE_LEDGER_ROW_SUFFIX } else { 0 };
        if count > snapshot.pgs.len() || Some(input.0.len()) != count.checked_mul(row_len) {
            return Err(invalid("ledger row count or length"));
        }
        let mut ledger = BTreeMap::new();
        for _ in 0..count {
            let entry = input.identity()?;
            let reporter = snapshot
                .node(entry.source.reporting_node_id())
                .ok_or_else(|| invalid("unknown ledger reporter"))?;
            if ledger
                .last_key_value()
                .is_some_and(|(&previous, _)| previous >= entry.pg)
                || !snapshot.pgs.contains_key(&entry.pg)
                || entry.successor.cluster_epoch() > snapshot.cluster_epoch()
                || entry.authority > snapshot.authority_incarnation
            {
                return Err(invalid("ledger row order or subject"));
            }
            if reporter
                .pg_observation(entry.pg)
                .is_some_and(|observation| {
                    observation.pending_metadata_command() == Some(entry.source.pending())
                })
            {
                return Err(invalid(
                    "ledger row still has its acknowledged pending source",
                ));
            }
            ledger.insert(
                entry.pg,
                RecordedRetirement {
                    identity: entry,
                    successor_order_sha256: input.take()?,
                    phase: if phases {
                        let tag = input.take::<1>()?[0];
                        let prune_command_sha256 = input.take()?;
                        match tag {
                            1 if prune_command_sha256 == [0; 32] => {
                                RetirementLedgerPhase::Acknowledged
                            }
                            1 => return Err(invalid("unpruned row has a prune command digest")),
                            2 => RetirementLedgerPhase::MarkerDeletionAuthorized {
                                prune_command_sha256,
                            },
                            _ => return Err(invalid("retirement ledger phase")),
                        }
                    } else {
                        RetirementLedgerPhase::Acknowledged
                    },
                },
            );
        }
        Ok(Self(ledger))
    }

    #[cfg(test)]
    pub(super) fn encode_phased_ledger(&self) -> Result<Vec<u8>, FormatError> {
        self.encode_ledger(true)
    }

    #[cfg(test)]
    pub(super) fn decode_phased_ledger(
        snapshot: &ClusterControlSnapshot,
        bytes: &[u8],
    ) -> Result<Self, FormatError> {
        let ledger = Self::decode_ledger(snapshot, bytes, true)?;
        ledger
            .validate_history_routes(snapshot)
            .map_err(|_| invalid("retirement ledger routes"))?;
        Ok(ledger)
    }
}

fn ledger_version(phases: bool) -> u16 {
    if phases {
        return PHASE_LEDGER_VERSION;
    }
    LEDGER_VERSION
}

fn decode_command(bytes: &[u8]) -> Result<AcknowledgePeeringRetirement, FormatError> {
    if bytes.len() != COMMAND_LEN {
        return Err(invalid("command length"));
    }
    let mut input = Reader::header(bytes, COMMAND_MAGIC, COMMAND_VERSION)?;
    let command = AcknowledgePeeringRetirement {
        identity: input.identity()?,
        observed_at_ms: input.u64()?,
        accepted_at_ms: input.u64()?,
        valid_until_ms: input.u64()?,
    };
    if !(command.observed_at_ms..command.valid_until_ms).contains(&command.accepted_at_ms) {
        return Err(invalid("command time interval"));
    }
    Ok(command)
}

fn put_header(out: &mut Vec<u8>, magic: &[u8; 4], version: u16) {
    out.extend_from_slice(magic);
    out.extend_from_slice(&version.to_be_bytes());
}

fn put_identity(out: &mut Vec<u8>, identity: RetirementIdentity) {
    put_receipt(
        out,
        PeeringRetirementReceiptQuery {
            pg: identity.pg,
            source: identity.source,
            successor: identity.successor,
            prefix: identity.prefix,
        },
    );
    out.extend_from_slice(&identity.authority.get().to_be_bytes());
    out.extend_from_slice(&identity.cohort_sha256);
}

pub(super) fn put_receipt(out: &mut Vec<u8>, receipt: PeeringRetirementReceiptQuery) {
    out.extend_from_slice(&receipt.pg.get().to_be_bytes());
    out.extend_from_slice(&receipt.source.reporting_node_id().as_u32().to_be_bytes());
    for command in [receipt.source.pending(), receipt.successor] {
        out.extend_from_slice(&command.cluster_epoch().get().to_be_bytes());
        out.extend_from_slice(&command.log_index().to_be_bytes());
        out.extend_from_slice(&command.command_checksum().to_be_bytes());
        out.extend_from_slice(&command.command_sha256());
    }
    append_candidate_peering_metadata_proof(out, receipt.prefix);
}

fn invalid(reason: &'static str) -> FormatError {
    FormatError::Invalid(reason)
}

pub(super) struct Reader<'a>(pub(super) &'a [u8]);

impl<'a> Reader<'a> {
    pub(super) fn header(
        bytes: &'a [u8],
        magic: &[u8; 4],
        version: u16,
    ) -> Result<Self, FormatError> {
        let tail = bytes.strip_prefix(magic).ok_or_else(|| invalid("magic"))?;
        let mut reader = Self(tail);
        if u16::from_be_bytes(reader.take()?) != version {
            return Err(invalid("version"));
        }
        Ok(reader)
    }

    pub(super) fn take<const N: usize>(&mut self) -> Result<[u8; N], FormatError> {
        let (value, tail) = self
            .0
            .split_first_chunk()
            .ok_or_else(|| invalid("length"))?;
        self.0 = tail;
        Ok(*value)
    }

    pub(super) fn u32(&mut self) -> Result<u32, FormatError> {
        Ok(u32::from_be_bytes(self.take()?))
    }

    pub(super) fn u64(&mut self) -> Result<u64, FormatError> {
        Ok(u64::from_be_bytes(self.take()?))
    }

    fn command_identity(&mut self) -> Result<PendingMetadataCommandObservation, FormatError> {
        Ok(PendingMetadataCommandObservation::new(
            ClusterEpoch::new(self.u64()?).ok_or_else(|| invalid("zero command epoch"))?,
            NonZeroU64::new(self.u64()?).ok_or_else(|| invalid("zero command index"))?,
            self.u64()?,
            self.take()?,
        ))
    }

    fn identity(&mut self) -> Result<RetirementIdentity, FormatError> {
        let PeeringRetirementReceiptQuery {
            pg,
            source,
            successor,
            prefix,
        } = self.receipt()?;
        Ok(RetirementIdentity {
            pg,
            source,
            successor,
            prefix,
            authority: AuthorityIncarnation::new(self.u64()?)
                .ok_or_else(|| invalid("zero authority"))?,
            cohort_sha256: self.take()?,
        })
    }

    pub(super) fn receipt(&mut self) -> Result<PeeringRetirementReceiptQuery, FormatError> {
        let pg = PgId::new(self.u32()?);
        let reporter = NodeId::new(self.u32()?);
        let source = PendingMetadataCommandRecovery::new(reporter, self.command_identity()?);
        let successor = self.command_identity()?;
        let prefix = decode_candidate_peering_metadata_proof(&self.take::<26>()?)
            .map_err(|_| invalid("proof encoding"))?;
        if source.pending().cluster_epoch() >= successor.cluster_epoch()
            || successor.log_index() != 1
            || prefix.applied_log_index() != 1
            || prefix.applied_log_hash()
                != metadata_command_log_hash(
                    successor.cluster_epoch(),
                    pg,
                    MetadataCommandLogIndex::new(1).expect("successor index"),
                    0,
                    successor.command_checksum(),
                )
        {
            return Err(invalid("successor prefix"));
        }
        Ok(PeeringRetirementReceiptQuery {
            pg,
            source,
            successor,
            prefix,
        })
    }
}

#[path = "terminal_acknowledgement_exchange.rs"]
pub(crate) mod exchange;

#[path = "terminal_acknowledgement_codec_tests.rs"]
#[cfg(test)]
mod tests;
