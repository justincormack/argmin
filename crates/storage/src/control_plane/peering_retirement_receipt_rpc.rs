// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

/// Positive, request-bound evidence from the authenticated control plane.
/// Only the client verifier can mint it; storage still owns route admission.
#[derive(Debug)]
pub(crate) struct ConfirmedPeeringRetirement {
    receipt: PeeringRetirementReceiptQuery,
    cluster_id: String,
    incarnation: u64,
    deadline: Instant,
    not_after_ms: u64,
}

impl ConfirmedPeeringRetirement {
    pub(crate) fn receipt(&self) -> PeeringRetirementReceiptQuery {
        self.receipt
    }

    pub(crate) fn matches_process(&self, cluster_id: &str, node: NodeId, incarnation: u64) -> bool {
        self.cluster_id == cluster_id
            && self.receipt.source.reporting_node_id() == node
            && self.incarnation == incarnation
    }

    pub(crate) fn deadline(&self) -> Instant {
        self.deadline
    }

    pub(crate) fn is_live(&self) -> bool {
        Instant::now() < self.deadline && crate::clock::current_time_millis() < self.not_after_ms
    }
}

#[derive(Debug)]
pub(crate) struct ConfirmedPeeringMarkerDeletion {
    binding: ConfirmedPeeringRetirement,
    prune_sha256: [u8; 32],
}

impl ConfirmedPeeringMarkerDeletion {
    pub(crate) fn deadline(&self) -> Instant {
        self.binding.deadline()
    }

    pub(crate) fn receipt(&self) -> PeeringRetirementReceiptQuery {
        self.binding.receipt()
    }

    pub(crate) fn prune_sha256(&self) -> [u8; 32] {
        self.prune_sha256
    }

    pub(crate) fn matches_process(&self, cluster_id: &str, node: NodeId, incarnation: u64) -> bool {
        self.binding.matches_process(cluster_id, node, incarnation)
    }

    pub(crate) fn is_live(&self) -> bool {
        self.binding.is_live()
    }
}

#[derive(Debug)]
pub(crate) struct ConfirmedPeeringMarkerCompletion {
    binding: ConfirmedPeeringRetirement,
    prune_sha256: [u8; 32],
}

impl ConfirmedPeeringMarkerCompletion {
    pub(crate) fn subject(&self) -> (PeeringRetirementReceiptQuery, [u8; 32]) {
        (self.binding.receipt(), self.prune_sha256)
    }

    pub(crate) fn matches_live_process(&self, cluster: &str, node: NodeId, incarnation: u64) -> bool {
        self.matches_process(cluster, node, incarnation) && self.is_live()
    }

    pub(crate) fn matches_process(&self, cluster: &str, node: NodeId, incarnation: u64) -> bool {
        self.binding.matches_process(cluster, node, incarnation)
    }

    pub(crate) fn is_live(&self) -> bool {
        self.binding.is_live()
    }

    pub(crate) fn deadline(&self) -> Instant {
        self.binding.deadline()
    }
}

enum VerifiedRetirementLookup {
    Acknowledgement(ConfirmedPeeringRetirement),
    MarkerDeletion(ConfirmedPeeringMarkerDeletion),
    MarkerCompletion(ConfirmedPeeringMarkerCompletion),
}

impl AuthenticatedUnixControlPlaneClient {
    /// Does not acquire any storage lock or authorize a mutation by itself.
    pub(crate) fn confirm_peering_retirement_acknowledgement(
        &self,
        receipt: PeeringRetirementReceiptQuery,
        deadline: Instant,
        not_after_ms: u64,
    ) -> Result<ConfirmedPeeringRetirement, ControlPlaneError> {
        match self.confirm_retirement_lookup(
            retirement_exchange::Purpose::Acknowledgement, receipt, deadline, not_after_ms,
        )? {
            VerifiedRetirementLookup::Acknowledgement(confirmation) => Ok(confirmation),
            VerifiedRetirementLookup::MarkerDeletion(_) => Err(ControlPlaneError::invariant_failure(
                "acknowledgement lookup returned marker deletion authority",
            )),
            VerifiedRetirementLookup::MarkerCompletion(_) => Err(ControlPlaneError::invariant_failure(
                "acknowledgement lookup returned marker completion",
            )),
        }
    }

    pub(crate) fn confirm_peering_marker_deletion(
        &self,
        receipt: PeeringRetirementReceiptQuery,
        deadline: Instant,
        not_after_ms: u64,
    ) -> Result<ConfirmedPeeringMarkerDeletion, ControlPlaneError> {
        match self.confirm_retirement_lookup(
            retirement_exchange::Purpose::MarkerDeletion, receipt, deadline, not_after_ms,
        )? {
            VerifiedRetirementLookup::MarkerDeletion(confirmation) => Ok(confirmation),
            _ => Err(ControlPlaneError::invariant_failure(
                "marker deletion lookup returned another purpose",
            )),
        }
    }

    pub(crate) fn confirm_peering_marker_completion(
        &self,
        receipt: PeeringRetirementReceiptQuery,
        prune_sha256: [u8; 32],
        deadline: Instant,
        not_after_ms: u64,
    ) -> Result<ConfirmedPeeringMarkerCompletion, ControlPlaneError> {
        match self.confirm_retirement_lookup(
            retirement_exchange::Purpose::MarkerCompletion(prune_sha256), receipt, deadline, not_after_ms,
        )? {
            VerifiedRetirementLookup::MarkerCompletion(confirmation) => Ok(confirmation),
            _ => Err(ControlPlaneError::invariant_failure("marker completion lookup returned another purpose")),
        }
    }

    fn confirm_retirement_lookup(
        &self,
        purpose: retirement_exchange::Purpose,
        receipt: PeeringRetirementReceiptQuery,
        deadline: Instant,
        not_after_ms: u64,
    ) -> Result<VerifiedRetirementLookup, ControlPlaneError> {
        let kind = ControlPlaneRpcKind::PeeringRetirementAcknowledgement;
        let ControlPlaneAuthPrincipal::StorageNode { incarnation, .. } =
            *self.credential.principal()
        else {
            return Err(ControlPlaneError::rpc_protocol(
                "retirement lookup requires a storage credential",
            ));
        };
        let started = Instant::now();
        let wall_now = crate::clock::current_time_millis();
        let not_after_ms =
            not_after_ms.min(wall_now.saturating_add(CONTROL_PLANE_RPC_READ_AUTH_REPLAY_WINDOW_MS));
        let deadline =
            deadline.min(started + Duration::from_millis(not_after_ms.saturating_sub(wall_now)));
        let mut endpoints = self.inner.endpoint_pass();
        let mut last_routing_error = None;
        while !endpoints.is_exhausted() {
            if Instant::now() >= deadline {
                return Err(ControlPlaneError::rpc_remote(
                    "retirement acknowledgement attempt expired",
                ));
            }
            let now = crate::clock::current_time_millis();
            let query = retirement_exchange::Query::begin(
                purpose,
                receipt,
                self.credential.principal(),
                now,
                not_after_ms,
            )?;
            let signed = self.sign_read_only_request(kind, now, query.encode())?;
            let response = self
                .inner
                .send_request_raw_response_with_endpoint_pass_until(
                    kind,
                    &signed,
                    deadline,
                    &mut endpoints,
                )?;
            let response = self.verify_runtime_map_response(
                kind,
                crate::clock::current_time_millis(),
                &response,
            )?;
            let payload = match decode_control_plane_rpc_response(response) {
                Err(error) if error.is_control_plane_leader_routing_rejection() => {
                    last_routing_error = Some(error);
                    self.inner.prefer_next_endpoint_after_failure(&endpoints);
                    continue;
                }
                result => result?,
            };
            query.require_live(crate::clock::current_time_millis())?;
            if Instant::now() >= deadline {
                return Err(ControlPlaneError::rpc_remote(
                    "retirement acknowledgement attempt expired",
                ));
            }
            let binding = ConfirmedPeeringRetirement {
                receipt,
                cluster_id: self.credential.cluster_id().to_owned(),
                incarnation,
                deadline,
                not_after_ms: query.not_after_ms,
            };
            let confirmation = match purpose {
                retirement_exchange::Purpose::Acknowledgement => {
                    query.require_reply(&payload)?;
                    VerifiedRetirementLookup::Acknowledgement(binding)
                }
                retirement_exchange::Purpose::MarkerDeletion => {
                    let prune_sha256 = query.require_marker_deletion_reply(&payload)?;
                    VerifiedRetirementLookup::MarkerDeletion(ConfirmedPeeringMarkerDeletion { binding, prune_sha256 })
                }
                retirement_exchange::Purpose::MarkerCompletion(prune_sha256) => {
                    query.require_marker_completion_reply(&payload)?;
                    VerifiedRetirementLookup::MarkerCompletion(ConfirmedPeeringMarkerCompletion { binding, prune_sha256 })
                }
            };
            query.require_live(crate::clock::current_time_millis())?;
            if Instant::now() >= deadline {
                return Err(ControlPlaneError::rpc_remote("retirement lookup expired during verification"));
            }
            self.inner.prefer_successful_endpoint(&endpoints);
            return Ok(confirmation);
        }
        Err(last_routing_error.expect("routing retry requires at least one endpoint"))
    }
}

#[cfg(test)]
pub(crate) fn test_peering_marker_deletion_socket(
    host: &mut crate::control_plane_raft_host::ControlPlaneRaftAuthorityHost,
    query: PeeringRetirementReceiptQuery,
    incarnation: u64,
) -> Result<ConfirmedPeeringMarkerDeletion, ControlPlaneError> {
    let dir = test_util::tempdir();
    let path = dir.path().join("marker-deletion-authorization.sock");
    let node = query.source.reporting_node_id().as_u32();
    let client = AuthenticatedUnixControlPlaneClient::new(
        UnixControlPlaneClient::new(&path),
        tests::storage_node_auth_credential("complete-log-rpc-test", node, incarnation),
    );
    test_with_peering_retirement_authority_socket(host, &path, node, || {}, || {
        client.confirm_peering_marker_deletion(
            query, Instant::now() + Duration::from_secs(2), crate::clock::current_time_millis() + 2_000,
        )
    })
}

#[cfg(test)]
pub(crate) fn test_peering_retirement_acknowledgement_socket(
    host: &mut crate::control_plane_raft_host::ControlPlaneRaftAuthorityHost,
    query: PeeringRetirementReceiptQuery,
    incarnation: u64,
    expected_error: Option<&str>,
) -> Option<ConfirmedPeeringRetirement> {
    use tests::storage_node_auth_credential;
    let dir = test_util::tempdir();
    let path = dir.path().join("retirement-ack.sock");
    let node = query.source.reporting_node_id().as_u32();
    let client = AuthenticatedUnixControlPlaneClient::new(
        UnixControlPlaneClient::new(&path),
        storage_node_auth_credential("complete-log-rpc-test", node, incarnation),
    );
    let result = test_with_peering_retirement_authority_socket(
        host,
        &path,
        node,
        || {},
        || {
            client.confirm_peering_retirement_acknowledgement(
                query,
                Instant::now() + Duration::from_secs(3),
                crate::clock::current_time_millis() + 4_000,
            )
        },
    );
    if let Some(expected_error) = expected_error {
        let error = result.unwrap_err();
        assert!(
            error.retained_diagnostic_message().contains(expected_error),
            "{error:?}"
        );
        None
    } else {
        Some(result.unwrap())
    }
}

#[cfg(test)]
pub(crate) fn test_with_peering_retirement_authority_socket<T>(
    host: &mut crate::control_plane_raft_host::ControlPlaneRaftAuthorityHost,
    path: &Path,
    node: u32,
    after_accept: impl FnOnce() + Send,
    action: impl FnOnce() -> T,
) -> T {
    use tests::{storage_node_auth_node_credential, storage_node_auth_verifier};
    let listener = UnixListener::bind(path).unwrap();
    listener.set_nonblocking(true).unwrap();
    let verifier = storage_node_auth_verifier(
        "complete-log-rpc-test",
        vec![storage_node_auth_node_credential(node)],
    );
    let result = std::thread::scope(|scope| {
        let serving = scope.spawn(move || {
            let until = Instant::now() + Duration::from_secs(3);
            let mut stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error)
                        if error.kind() == ErrorKind::WouldBlock && Instant::now() < until =>
                    {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Err(error) => {
                        panic!("retirement acknowledgement fixture did not connect: {error}")
                    }
                }
            };
            stream.set_nonblocking(false).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            stream
                .set_write_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            after_accept();
            handle_control_plane_unix_stream_with_auth(
                host,
                &mut stream,
                crate::clock::current_time_millis(),
                &verifier,
            )
            .unwrap();
        });
        let result = action();
        serving.join().unwrap();
        result
    });
    std::fs::remove_file(path).unwrap();
    result
}

fn build_peering_retirement_acknowledgement_response(
    authority: &impl ControlPlaneRuntimeMapSource,
    payload: &[u8],
    auth: ControlPlaneUnixResponseAuth,
    now_ms: u64,
    mut response_now_ms: impl FnMut() -> Result<u64, ControlPlaneError>,
) -> Result<ControlPlaneRpcResponse, ControlPlaneError> {
    let kind = ControlPlaneRpcKind::PeeringRetirementAcknowledgement;
    let query = retirement_exchange::Query::decode(payload)?;
    query.require_reporter(&auth.target)?;
    query.require_live(now_ms)?;
    let ControlPlaneAuthPrincipal::StorageNode { incarnation, .. } = auth.target else {
        return Err(ControlPlaneError::rpc_protocol(
            "retirement acknowledgement requires a storage reporter",
        ));
    };
    let observed = match query.purpose {
        retirement_exchange::Purpose::Acknowledgement => authority
            .read_peering_retirement_acknowledgement(query.receipt, incarnation)
            .and_then(|matched| if matched { Ok(query.confirmation()) } else {
                Err(ControlPlaneError::rpc_remote("no exact committed retirement acknowledgement"))
            }),
        retirement_exchange::Purpose::MarkerDeletion => authority
            .read_peering_marker_deletion_authorization(query.receipt, incarnation, now_ms, query.not_after_ms)
            .and_then(|digest| digest
                .map(|digest| query.marker_deletion_confirmation(digest))
                .ok_or_else(|| ControlPlaneError::rpc_remote("no exact committed marker deletion authorization"))),
        retirement_exchange::Purpose::MarkerCompletion(prune_sha256) => authority
            .read_peering_marker_completion(query.receipt, prune_sha256, incarnation, now_ms, query.not_after_ms)
            .and_then(|found| if found {
                Ok(query.marker_completion_confirmation())
            } else {
                Err(ControlPlaneError::rpc_remote("no exact durable marker completion"))
            }),
    };
    let after_read = response_now_ms()?;
    let expired =
        || ControlPlaneError::rpc_remote("retirement acknowledgement expired before response");
    let result = match observed {
        Err(error) => Err(error),
        Ok(confirmation) if after_read >= now_ms && after_read < query.not_after_ms => Ok(confirmation),
        Ok(_) => Err(expired()),
    };
    let positive = result.is_ok();
    let response = build_control_plane_verified_response(
        kind,
        result,
        Some(ControlPlaneUnixResponseAuth {
            credential: auth.credential.clone(),
            target: auth.target.clone(),
            operation: auth.operation,
        }),
        after_read,
    )?;
    if positive {
        let after_signing = response_now_ms()?;
        if after_signing < after_read || after_signing >= query.not_after_ms {
            return build_control_plane_verified_response(
                kind,
                Err(expired()),
                Some(auth),
                after_signing,
            );
        }
    }
    Ok(response)
}
