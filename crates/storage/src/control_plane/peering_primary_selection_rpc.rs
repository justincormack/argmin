// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use peering_abandonment::primary_selection::wire as peering_selection_wire;
use peering_abandonment::primary_selection::{PrimarySelectionFields, PrimarySelectionQuery};

const PEERING_STORAGE_READ_RPC_ENVELOPE_LIMIT: usize = 4096;

#[derive(Debug, Clone, Copy)]
pub(crate) struct PeeringPrimarySelectionSubject {
    pub(crate) pg: PgId,
    pub(crate) destination_epoch: ClusterEpoch,
    pub(crate) source: PendingMetadataCommandObservation,
    pub(crate) not_after_ms: u64,
}

/// Authenticated observations for the storage-node admission layer. This
/// holder is not a route or mutation permit.
#[derive(Debug)]
#[allow(dead_code)] // Consumed by the follow-up local route admission.
pub(crate) struct AuthenticatedPeeringPrimarySelection {
    fields: PrimarySelectionFields,
    deadline: Instant,
    portable_valid_until_ms: u64,
    cluster_id: String,
}

pub(crate) use peering_abandonment::primary_selection::cohort_sha256 as peering_primary_cohort_sha256;

#[cfg(test)]
pub(crate) struct ValidatedPeeringPrimarySelection {
    pub(crate) tip: PgMetadataProof,
    pub(crate) deadline: Instant,
    pub(crate) portable_valid_until_ms: u64,
}

#[cfg(test)]
impl AuthenticatedPeeringPrimarySelection {
    pub(crate) fn require_local_subject(
        &self,
        local: PeeringPrimarySelectionLocalSubject<'_>,
    ) -> Result<ValidatedPeeringPrimarySelection, ControlPlaneError> {
        let fields = &self.fields;
        if self.cluster_id != local.cluster_id
            || fields.authority_incarnation != local.authority
            || fields.query.node_incarnation.get() != local.incarnation
            || fields.query.pg != local.pg
            || fields.query.destination_epoch != local.destination
            || fields.primary != local.report.reporting_node_id()
            || fields.query.source != local.report.pending()
            || fields.cohort_sha256 != local.cohort
        {
            return Err(ControlPlaneError::rpc_protocol(
                "authenticated Peering selection does not match the installed route subject"
                    .to_owned(),
            ));
        }
        if Instant::now() >= self.deadline {
            return Err(ControlPlaneError::rpc_remote(
                "Peering primary selection reply expired".to_owned(),
            ));
        }
        Ok(ValidatedPeeringPrimarySelection {
            tip: fields.historical_tip,
            deadline: self.deadline,
            portable_valid_until_ms: self.portable_valid_until_ms,
        })
    }
}

#[cfg(test)]
pub(crate) struct PeeringPrimarySelectionLocalSubject<'a> {
    pub(crate) cluster_id: &'a str,
    pub(crate) authority: AuthorityIncarnation,
    pub(crate) incarnation: u64,
    pub(crate) pg: PgId,
    pub(crate) destination: ClusterEpoch,
    pub(crate) report: PendingMetadataCommandRecovery,
    pub(crate) cohort: [u8; 32],
}

impl AuthenticatedUnixControlPlaneClient {
    pub(crate) fn peering_primary_selection(
        &self,
        subject: PeeringPrimarySelectionSubject,
        deadline: Instant,
    ) -> Result<AuthenticatedPeeringPrimarySelection, ControlPlaneError> {
        self.peering_primary_selection_with_clock(
            subject,
            deadline,
            crate::clock::current_time_millis,
        )
    }

    fn peering_primary_selection_with_clock(
        &self,
        subject: PeeringPrimarySelectionSubject,
        deadline: Instant,
        mut now_ms: impl FnMut() -> u64,
    ) -> Result<AuthenticatedPeeringPrimarySelection, ControlPlaneError> {
        let ControlPlaneAuthPrincipal::StorageNode {
            node_id,
            incarnation,
        } = *self.credential.principal()
        else {
            return Err(ControlPlaneError::rpc_protocol(
                "Peering primary selection requires a storage-node credential".to_owned(),
            ));
        };
        let node_incarnation = NonZeroU64::new(incarnation).ok_or_else(|| {
            ControlPlaneError::rpc_protocol("zero Peering selection process incarnation".to_owned())
        })?;
        let mut endpoint_pass = self.inner.endpoint_pass();
        let mut last_routing_error = None;
        while !endpoint_pass.is_exhausted() {
            let attempt_started = Instant::now();
            let now = now_ms();
            if now >= subject.not_after_ms || Instant::now() >= deadline {
                return Err(ControlPlaneError::rpc_remote(
                    "Peering primary selection query expired".to_owned(),
                ));
            }
            let mut attempt_id = [0; 16];
            argmin_crypto::random::fill(&mut attempt_id).map_err(|_| {
                ControlPlaneError::rpc_protocol(
                    "could not generate Peering selection attempt identity".to_owned(),
                )
            })?;
            let request = peering_selection_wire::Request::new(
                PrimarySelectionQuery {
                    pg: subject.pg,
                    destination_epoch: subject.destination_epoch,
                    node_incarnation,
                    source: subject.source,
                    not_after_ms: subject.not_after_ms,
                },
                attempt_id,
            )
            .map_err(|error| ControlPlaneError::rpc_protocol(error.to_string()))?;
            let kind = ControlPlaneRpcKind::PeeringPrimarySelection;
            let signed = self.sign_read_only_request(kind, now, request.encode())?;
            let response = self
                .inner
                .send_request_raw_response_with_endpoint_pass_until(
                    kind,
                    &signed,
                    deadline,
                    &mut endpoint_pass,
                )?;
            let response = self.verify_runtime_map_response(kind, now_ms(), &response)?;
            let payload = match decode_control_plane_rpc_response(response) {
                Err(error) if error.is_control_plane_leader_routing_rejection() => {
                    last_routing_error = Some(error);
                    self.inner
                        .prefer_next_endpoint_after_failure(&endpoint_pass);
                    continue;
                }
                result => result?,
            };
            let fields = request
                .decode_reply(&payload, node_id)
                .map_err(|error| ControlPlaneError::rpc_protocol(error.to_string()))?;
            let anchor = Instant::now();
            let wall_now = now_ms();
            let conservative_cutoff = fields
                .valid_until_ms
                .saturating_sub(crate::control_plane_lease::CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS);
            let remaining_ms = conservative_cutoff.saturating_sub(wall_now);
            // A wall-clock correction during the RPC must not recover time
            // already spent in transit. Take the earlier projection.
            let elapsed_bound = attempt_started
                .checked_add(Duration::from_millis(
                    conservative_cutoff.saturating_sub(now),
                ))
                .unwrap_or(attempt_started);
            let deadline = deadline.min(elapsed_bound).min(
                anchor
                    .checked_add(Duration::from_millis(remaining_ms))
                    .unwrap_or(anchor),
            );
            if Instant::now() >= deadline {
                return Err(ControlPlaneError::rpc_remote(
                    "Peering primary selection reply expired".to_owned(),
                ));
            }
            self.inner.prefer_successful_endpoint(&endpoint_pass);
            return Ok(AuthenticatedPeeringPrimarySelection {
                fields,
                deadline,
                portable_valid_until_ms: conservative_cutoff,
                cluster_id: self.credential.cluster_id().to_owned(),
            });
        }
        Err(last_routing_error
            .expect("Peering selection routing retry requires at least one endpoint"))
    }
}

/// An authenticated selection request passed to the authority's read path.
#[doc(hidden)]
pub struct PeeringPrimarySelectionIssue {
    request: peering_selection_wire::Request,
    node: NodeId,
    incarnation: u64,
    now_ms: u64,
}

/// Private payload with the authority's absolute, non-extending cutoff.
#[doc(hidden)]
pub struct PreparedPeeringPrimarySelection {
    payload: Vec<u8>,
    issued_at_ms: u64,
    valid_until_ms: u64,
}

impl PeeringPrimarySelectionIssue {
    pub(crate) fn with_authority_clock(
        mut self,
        sample: impl FnOnce(u64) -> Result<u64, ControlPlaneError>,
    ) -> Result<Self, ControlPlaneError> {
        let sampled = sample(self.now_ms)?;
        if sampled < self.now_ms {
            return Err(ControlPlaneError::rpc_remote(
                "Peering primary selection authority time moved backwards".to_owned(),
            ));
        }
        self.now_ms = sampled;
        Ok(self)
    }

    pub(crate) fn prepare(
        self,
        snapshot: &ClusterControlSnapshot,
    ) -> Result<PreparedPeeringPrimarySelection, ControlPlaneError> {
        let (payload, valid_until_ms) = self
            .request
            .issue(snapshot, self.node, self.incarnation, self.now_ms)
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        Ok(PreparedPeeringPrimarySelection {
            payload,
            issued_at_ms: self.now_ms,
            valid_until_ms,
        })
    }
}

impl ControlPlaneUnixAuthVerifier {
    fn verify_peering_storage_read_request(
        &self,
        kind: ControlPlaneRpcKind,
        payload: &[u8],
        now_ms: u64,
    ) -> Result<VerifiedStorageNodeHeartbeatRefresh, ControlPlaneError> {
        let operation = ControlPlaneAuthOperation::StorageRuntimeMapRefresh;
        let label = match kind {
            ControlPlaneRpcKind::PeeringPrimarySelection => "Peering primary selection",
            ControlPlaneRpcKind::PeeringRetirementAcknowledgement => "Peering retirement acknowledgement",
            _ => return Err(ControlPlaneError::rpc_protocol("not a Peering storage read")),
        };
        let envelope = ControlPlaneAuthEnvelope::decode_frame_classified(
            payload,
            PEERING_STORAGE_READ_RPC_ENVELOPE_LIMIT,
        )
        .map_err(|error| {
            self.metrics.record_rejected(
                operation,
                control_plane_auth_envelope_decode_rejection_reason(payload, &error),
            );
            error.into_control_plane_error()
        })?;
        let source = envelope.header().source();
        let ControlPlaneAuthPrincipal::StorageNode {
            node_id,
            incarnation,
        } = *source
        else {
            self.metrics
                .record_rejected(operation, ControlPlaneAuthRejectionReason::WrongRole);
            return Err(ControlPlaneError::rpc_protocol(
                format!("{label} requires a storage-node principal"),
            ));
        };
        let node_credentials = self.storage_node_credentials.get(&node_id).ok_or_else(|| {
            self.metrics.record_rejected(
                operation,
                ControlPlaneAuthRejectionReason::UnknownCredential,
            );
            ControlPlaneError::rpc_protocol(
                format!("{label} requires a known storage-node credential"),
            )
        })?;
        let credentials = node_credentials
            .iter()
            .map(|credential| {
                credential.scoped_for_cluster_and_incarnation(&self.cluster_id, incarnation)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let verifier = ControlPlaneScopedCredentialStore::new(credentials)?;
        let target = ControlPlaneAuthTarget::Service(ControlPlaneAuthService::ControlPlane);
        let (credential_id, credential_version) = match verifier.verify_envelope(
            crate::control_plane_auth::ControlPlaneAuthVerificationInput {
                envelope: &envelope,
                expected_cluster_id: &self.cluster_id,
                expected_source: source,
                expected_target: &target,
                expected_operation: operation,
                replay_policy: control_plane_rpc_auth_replay_policy(now_ms),
            },
        ) {
            ControlPlaneAuthDecision::Accepted {
                credential_id,
                credential_version,
            } => (credential_id, credential_version),
            ControlPlaneAuthDecision::Rejected { reason } => {
                self.metrics.record_rejected(operation, reason);
                return Err(ControlPlaneError::rpc_protocol(format!(
                    "{label} authentication rejected: {reason:?}"
                )));
            }
        };
        let payload = read_authenticated_control_plane_rpc_payload(
            kind,
            envelope.payload(),
        )
        .inspect_err(|_| {
            self.metrics
                .record_rejected(operation, ControlPlaneAuthRejectionReason::WrongRole);
        })?;
        if kind == ControlPlaneRpcKind::PeeringRetirementAcknowledgement {
            let query = retirement_exchange::Query::decode(&payload)?;
            query.require_reporter(source)?;
            query.require_live(now_ms)?;
            if envelope
                .header()
                .expires_at_ms()
                .is_none_or(|expires| query.not_after_ms > expires)
            {
                return Err(ControlPlaneError::rpc_protocol(
                    "retirement query outlives its authenticated envelope",
                ));
            }
        }
        let response_credential = matching_storage_node_auth_credential(
            node_credentials,
            &credential_id,
            credential_version,
        )?
        .runtime_map_response_credential_for_cluster_and_incarnation(
            &self.cluster_id,
            incarnation,
        )?;
        self.metrics.record_accepted(operation);
        Ok(VerifiedStorageNodeHeartbeatRefresh {
            payload,
            response_credential,
            response_target: source.clone(),
        })
    }
}

fn build_peering_selection_response(
    authority: &impl ControlPlaneRuntimeMapSource,
    payload: &[u8],
    response_auth: ControlPlaneUnixResponseAuth,
    now_ms: u64,
    mut response_now_ms: impl FnMut() -> Result<u64, ControlPlaneError>,
) -> Result<ControlPlaneRpcResponse, ControlPlaneError> {
    let ControlPlaneAuthPrincipal::StorageNode {
        node_id,
        incarnation,
    } = response_auth.target
    else {
        return Err(ControlPlaneError::rpc_protocol(
            "Peering selection response requires a storage-node target".to_owned(),
        ));
    };
    let prepared = peering_selection_wire::Request::decode(payload)
        .map_err(|error| ControlPlaneError::rpc_protocol(error.to_string()))
        .and_then(|request| {
            authority.prepare_peering_primary_selection(PeeringPrimarySelectionIssue {
                request,
                node: node_id,
                incarnation,
                now_ms,
            })
        });
    let kind = ControlPlaneRpcKind::PeeringPrimarySelection;
    let after = response_now_ms()?;
    let expired = || {
        ControlPlaneError::rpc_remote(
            "Peering primary selection expired before response".to_owned(),
        )
    };
    let prepared = match prepared {
        Ok(prepared) if after >= prepared.issued_at_ms && after < prepared.valid_until_ms => {
            prepared
        }
        result => {
            return build_control_plane_verified_response(
                kind,
                Err(result.err().unwrap_or_else(expired)),
                Some(response_auth),
                after,
            )
        }
    };
    let payload = sign_control_plane_response_payload(
        kind,
        &response_auth.credential,
        response_auth.target.clone(),
        response_auth.operation,
        after,
        encode_control_plane_rpc_response(Ok(prepared.payload))?,
    )?;
    let after_signing = response_now_ms()?;
    if after_signing < after || after_signing >= prepared.valid_until_ms {
        return build_control_plane_verified_response(
            kind,
            Err(expired()),
            Some(response_auth),
            after_signing,
        );
    }
    Ok(ControlPlaneRpcResponse { kind, payload })
}
