// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

fn fixture_row(pg: u32, hash: u64) -> RetirementIdentity {
    let command = |epoch, index, crc, sha| {
        PendingMetadataCommandObservation::new(
            ClusterEpoch::new(epoch).unwrap(),
            NonZeroU64::new(index).unwrap(),
            crc,
            [sha; 32],
        )
    };
    RetirementIdentity {
        pg: PgId::new(pg),
        source: PendingMetadataCommandRecovery::new(NodeId::new(4), command(5, 7, 42, 0x93)),
        successor: command(6, 1, 55, 0xb7),
        prefix: PgMetadataProof::current(1, hash, 42),
        authority: AuthorityIncarnation::new(11).unwrap(),
        cohort_sha256: [0x77; 32],
    }
}

fn fixture_snapshot() -> ClusterControlSnapshot {
    let mut snapshot = ClusterControlSnapshot::empty();
    snapshot.cluster_epoch = ClusterEpoch::new(6).unwrap();
    snapshot.authority_incarnation = AuthorityIncarnation::new(11).unwrap();
    snapshot.nodes.insert(
        NodeId::new(4),
        NodeControlRecord::new(NodeId::new(4), NodeMembershipState::Active),
    );
    for pg in [3, 4].map(PgId::new) {
        snapshot
            .pgs
            .insert(pg, PgControlRecord::new(pg, vec![NodeId::new(4)]));
    }
    snapshot
}

#[test]
fn peering_retirement_freezes_v1_command_and_v2_ledger() {
    let mut predecessor =
        include_str!("../testdata/peering_retirement_acknowledgement_carriers_v1.hex")
            .lines()
            .map(crate::tests::frozen_hex_fixture);
    let mut frozen = include_str!("../testdata/peering_retirement_acknowledgement_ledgers_v2.hex")
        .lines()
        .map(crate::tests::frozen_hex_fixture);
    let first = fixture_row(3, 0xd57f_d74c_1443_e133);
    let second = fixture_row(4, 0xb714_b841_d093_a214);
    let command = AcknowledgePeeringRetirement {
        identity: first,
        observed_at_ms: 10_000,
        accepted_at_ms: 10_001,
        valid_until_ms: 10_500,
    };
    let command_bytes = predecessor.next().unwrap();
    assert_eq!(command.encode_candidate_log_input(), command_bytes);
    assert_eq!(decode_command(&command_bytes).unwrap(), command);
    let snapshot = fixture_snapshot();
    assert!(
        PeeringRetirementAcknowledgements::decode_candidate_ledger(&snapshot, &command_bytes)
            .is_err()
    );
    for rows in [&[][..], &[first], &[first, second]] {
        let ledger = PeeringRetirementAcknowledgements(
            rows.iter()
                .map(|entry| (entry.pg, RecordedRetirement::new(*entry, &[NodeId::new(4)])))
                .collect(),
        );
        assert!(matches!(
            PeeringRetirementAcknowledgements::decode_candidate_ledger(
                &snapshot,
                &predecessor.next().unwrap()
            ),
            Err(FormatError::Invalid("version"))
        ));
        let exact = frozen.next().unwrap();
        assert_eq!(ledger.encode_candidate_ledger().unwrap(), exact);
        assert_eq!(
            PeeringRetirementAcknowledgements::decode_candidate_ledger(&snapshot, &exact).unwrap(),
            ledger
        );
        assert!(decode_command(&exact).is_err());
    }
    assert!(predecessor.next().is_none());
    assert!(frozen.next().is_none());
}

#[test]
fn peering_receipt_completion_v1_input_is_exact_and_not_prune() {
    let frozen_prune = crate::tests::frozen_hex_fixture(include_str!(
        "../testdata/peering_retirement_prune_input_v1.hex"
    ));
    let prune = PrunePeeringRetirement::decode(&frozen_prune).unwrap();
    let completion = RetirePeeringMarkerAuthorization {
        receipt: prune.receipt,
        prune_sha256: [0x5a; 32],
        access_epoch: prune.access_epoch,
        authority: prune.authority,
        reporter_incarnation: prune.reporter_incarnation,
        endpoint_sha256: prune.endpoint_sha256,
        accepted_at_ms: prune.accepted_at_ms,
        valid_until_ms: prune.valid_until_ms,
    };
    let bytes = crate::tests::frozen_hex_fixture(include_str!(
        "../testdata/peering_retirement_completion_input_v1.hex"
    ));
    assert_eq!(completion.encode(), bytes);
    assert_eq!(
        RetirePeeringMarkerAuthorization::decode(&bytes).unwrap(),
        completion
    );
    assert!(PrunePeeringRetirement::decode(&bytes).is_err());
    assert!(RetirePeeringMarkerAuthorization::decode(&frozen_prune).is_err());
    for end in 0..bytes.len() {
        assert!(RetirePeeringMarkerAuthorization::decode(&bytes[..end]).is_err());
    }
    let mut trailing = bytes;
    trailing.push(0);
    assert!(RetirePeeringMarkerAuthorization::decode(&trailing).is_err());
}

#[test]
fn peering_receipt_prune_v1_replay_input_is_exact() {
    let row = fixture_row(3, 0xd57f_d74c_1443_e133);
    let command = PrunePeeringRetirement {
        receipt: PeeringRetirementReceiptQuery {
            pg: row.pg,
            source: row.source,
            successor: row.successor,
            prefix: row.prefix,
        },
        acknowledgement_sha256: RecordedRetirement::new(row, &[NodeId::new(4)])
            .acknowledgement_sha256(),
        access_epoch: ClusterEpoch::new(6).unwrap(),
        authority: AuthorityIncarnation::new(11).unwrap(),
        reporter_incarnation: 1,
        accepted_at_ms: 10_001,
        valid_until_ms: 10_500,
        endpoint_sha256: checksum::sha256::digest(b"/pruned-node.sock"),
    };
    let bytes = crate::tests::frozen_hex_fixture(include_str!(
        "../testdata/peering_retirement_prune_input_v1.hex"
    ));
    assert_eq!(command.encode(), bytes);
    assert_eq!(PrunePeeringRetirement::decode(&bytes).unwrap(), command);
    assert!(decode_command(&bytes).is_err());
    for end in 0..bytes.len() {
        assert!(PrunePeeringRetirement::decode(&bytes[..end]).is_err());
    }
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(PrunePeeringRetirement::decode(&trailing).is_err());
    for (offset, value) in [
        (0, b'X'), // Magic.
        (5, 2),    // Inner version.
        (191, 5),  // Access epoch precedes the successor.
        (199, 0),  // Zero authority.
        (207, 0),  // Zero reporter incarnation.
        (214, 45), // Acceptance exceeds the recorded cutoff.
    ] {
        let mut damaged = bytes.clone();
        damaged[offset] = value;
        assert!(
            PrunePeeringRetirement::decode(&damaged).is_err(),
            "offset {offset}"
        );
    }
}

#[test]
fn peering_retirement_phased_ledger_v4_is_exact_and_fail_closed() {
    let mut snapshot = fixture_snapshot();
    let first = fixture_row(3, 0xd57f_d74c_1443_e133);
    let second = fixture_row(4, 0xb714_b841_d093_a214);
    let mut historical = snapshot.clone();
    historical.cluster_epoch = first.source.pending().cluster_epoch();
    for pg in historical.pgs.values_mut() {
        pg.state = PgState::Active;
        pg.active_primary = Some(first.source.reporting_node_id());
    }
    snapshot
        .history
        .push(ClusterMapHistoryRecord::from_snapshot(&historical));
    let ack = RetirementLedgerPhase::Acknowledged;
    let command = crate::tests::frozen_hex_fixture(include_str!(
        "../testdata/peering_retirement_prune_input_v1.hex"
    ));
    let prune = RetirementLedgerPhase::MarkerDeletionAuthorized {
        prune_command_sha256: checksum::sha256::digest(&command),
    };
    let cases = [
        vec![],
        vec![(first, ack)],
        vec![(first, prune)],
        vec![(first, ack), (second, prune)],
    ];
    let frozen = include_str!("../testdata/peering_retirement_phased_ledgers_v4.hex")
        .lines()
        .map(crate::tests::frozen_hex_fixture)
        .collect::<Vec<_>>();
    assert_eq!(cases.len(), frozen.len());
    for (rows, exact) in cases.into_iter().zip(&frozen) {
        let ledger = PeeringRetirementAcknowledgements(
            rows.into_iter()
                .map(|(identity, phase)| {
                    let mut record = RecordedRetirement::new(identity, &[NodeId::new(4)]);
                    record.phase = phase;
                    (identity.pg, record)
                })
                .collect(),
        );
        assert_eq!(ledger.encode_phased_ledger().unwrap(), *exact);
        assert_eq!(
            PeeringRetirementAcknowledgements::decode_phased_ledger(&snapshot, exact).unwrap(),
            ledger,
        );
        assert!(matches!(
            PeeringRetirementAcknowledgements::decode_candidate_ledger(&snapshot, exact),
            Err(FormatError::Invalid("version"))
        ));
        for end in 0..exact.len() {
            assert!(PeeringRetirementAcknowledgements::decode_phased_ledger(
                &snapshot,
                &exact[..end]
            )
            .is_err());
        }
    }
    for predecessor in include_str!("../testdata/peering_retirement_acknowledgement_ledgers_v2.hex")
        .lines()
        .chain(include_str!("../testdata/peering_retirement_phased_ledgers_v3.hex").lines())
        .map(crate::tests::frozen_hex_fixture)
    {
        assert!(matches!(
            PeeringRetirementAcknowledgements::decode_phased_ledger(&snapshot, &predecessor),
            Err(FormatError::Invalid("version"))
        ));
    }
    let mut invalid_phase = frozen[2].clone();
    let phase_offset = HEADER_LEN + 4 + LEDGER_ROW_LEN;
    for invalid in [0, 3, 255] {
        invalid_phase[phase_offset] = invalid;
        assert!(matches!(
            PeeringRetirementAcknowledgements::decode_phased_ledger(&snapshot, &invalid_phase),
            Err(FormatError::Invalid("retirement ledger phase"))
        ));
    }
    invalid_phase[phase_offset] = 1;
    assert!(matches!(
        PeeringRetirementAcknowledgements::decode_phased_ledger(&snapshot, &invalid_phase),
        Err(FormatError::Invalid(
            "unpruned row has a prune command digest"
        ))
    ));
    let mut duplicate_pg = frozen[3].clone();
    let first_pg = duplicate_pg[HEADER_LEN + 4..HEADER_LEN + 8].to_vec();
    let second_offset = HEADER_LEN + 4 + LEDGER_ROW_LEN + PHASE_LEDGER_ROW_SUFFIX;
    // Copy the entire first row to retain a valid PG-bound hash on both rows.
    let row = duplicate_pg[HEADER_LEN + 4..second_offset].to_vec();
    duplicate_pg[second_offset..].copy_from_slice(&row);
    assert_eq!(&duplicate_pg[second_offset..second_offset + 4], first_pg);
    assert!(matches!(
        PeeringRetirementAcknowledgements::decode_phased_ledger(&snapshot, &duplicate_pg),
        Err(FormatError::Invalid("ledger row order or subject"))
    ));
    snapshot.history.clear();
    assert!(matches!(
        PeeringRetirementAcknowledgements::decode_phased_ledger(&snapshot, &frozen[2]),
        Err(FormatError::Invalid("retirement ledger routes"))
    ));
}

#[test]
fn peering_retirement_carriers_reject_noncanonical_or_crossed_evidence() {
    let identity = fixture_row(3, 0xd57f_d74c_1443_e133);
    let command = AcknowledgePeeringRetirement {
        identity,
        observed_at_ms: 10_000,
        accepted_at_ms: 10_001,
        valid_until_ms: 10_500,
    };
    let bytes = command.encode_candidate_log_input();
    for end in 0..bytes.len() {
        assert!(decode_command(&bytes[..end]).is_err());
    }
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(decode_command(&trailing).is_err());
    for (offset, value, reason) in [
        (5, 2, "version"),
        (21, 6, "successor prefix"), // Source epoch now equals destination.
        (85, 2, "successor prefix"),
        (134, 2, "proof encoding"),
        (143, 0, "proof encoding"),
        (142, 0, "successor prefix"), // Matched position but crossed log hash.
    ] {
        let mut bad = bytes.clone();
        bad[offset] = value;
        assert!(
            matches!(decode_command(&bad), Err(FormatError::Invalid(actual)) if actual == reason),
            "offset {offset}: {:?}",
            decode_command(&bad)
        );
    }
    assert!(matches!(
        decode_command(
            &AcknowledgePeeringRetirement {
                accepted_at_ms: command.valid_until_ms,
                ..command
            }
            .encode_candidate_log_input()
        ),
        Err(FormatError::Invalid("command time interval"))
    ));

    let snapshot = fixture_snapshot();
    let second = fixture_row(4, 0xb714_b841_d093_a214);
    let read = |snapshot: &ClusterControlSnapshot, rows: &[RetirementIdentity]| {
        let mut bytes = Vec::new();
        put_header(&mut bytes, LEDGER_MAGIC, LEDGER_VERSION);
        bytes.extend_from_slice(&(rows.len() as u32).to_be_bytes());
        for &row in rows {
            put_identity(&mut bytes, row);
            bytes.extend_from_slice(&successor_order_sha256(&[NodeId::new(4)]));
        }
        PeeringRetirementAcknowledgements::decode_candidate_ledger(snapshot, &bytes)
    };
    assert!(matches!(
        read(&snapshot, &[identity, identity]),
        Err(FormatError::Invalid("ledger row order or subject"))
    ));
    assert!(matches!(
        read(&snapshot, &[second, identity]),
        Err(FormatError::Invalid("ledger row order or subject"))
    ));
    assert!(matches!(
        read(&snapshot, &[identity, identity, identity]),
        Err(FormatError::Invalid("ledger row count or length"))
    ));
    assert!(matches!(
        read(
            &snapshot,
            &[RetirementIdentity {
                authority: AuthorityIncarnation::new(12).unwrap(),
                ..identity
            }]
        ),
        Err(FormatError::Invalid("ledger row order or subject"))
    ));
    let mut no_pg = snapshot.clone();
    no_pg.pgs.remove(&identity.pg);
    assert!(matches!(
        read(&no_pg, &[identity]),
        Err(FormatError::Invalid("ledger row order or subject"))
    ));
    let mut no_reporter = snapshot;
    no_reporter.nodes.clear();
    assert!(matches!(
        read(&no_reporter, &[identity]),
        Err(FormatError::Invalid("unknown ledger reporter"))
    ));
}

#[test]
fn peering_retirement_v36_snapshot_requires_canonical_ledger_field() {
    let mut snapshot = fixture_snapshot();
    let identity = fixture_row(3, 0xd57f_d74c_1443_e133);
    let mut historical = snapshot.clone();
    historical.cluster_epoch = identity.source.pending().cluster_epoch();
    historical.pgs.retain(|pg, _| *pg == identity.pg);
    let source = historical.pgs.get_mut(&identity.pg).unwrap();
    source.state = PgState::Active;
    source.active_primary = Some(identity.source.reporting_node_id());
    snapshot
        .history
        .push(ClusterMapHistoryRecord::from_snapshot(&historical));
    let base = format_snapshot(&snapshot);
    assert!(!base.contains("peering_retirement_acknowledgements="));
    snapshot.peering_retirement_acknowledgements =
        PeeringRetirementAcknowledgements(BTreeMap::from([(
            identity.pg,
            RecordedRetirement::new(identity, &[NodeId::new(4)]),
        )]));
    let mut frozen = include_str!("../testdata/peering_retirement_phased_ledgers_v4.hex").lines();
    let empty = frozen.next().unwrap();
    let single = frozen.next().unwrap();
    let field = format!("peering_retirement_acknowledgements={single}\n");
    let valid = format!("{base}{field}");
    assert_eq!(format_snapshot(&snapshot), valid);
    let bytes = crate::control_plane_command::encode_control_plane_snapshot(&snapshot).unwrap();
    assert_eq!(
        bytes,
        crate::tests::frozen_hex_fixture(include_str!(
            "../testdata/state_v36_cpts_v4_snapshot_v1_acknowledged.hex"
        ))
    );
    assert_eq!(
        crate::control_plane_command::decode_control_plane_snapshot(&bytes).unwrap(),
        snapshot
    );
    let authorized = crate::tests::frozen_hex_fixture(include_str!(
        "../testdata/state_v36_cpts_v4_snapshot_v1_deletion_authorized.hex"
    ));
    let restored =
        crate::control_plane_command::decode_control_plane_snapshot(&authorized).unwrap();
    assert_eq!(
        crate::control_plane_command::encode_control_plane_snapshot(&restored).unwrap(),
        authorized
    );
    let cmd = crate::tests::frozen_hex_fixture(include_str!(
        "../testdata/peering_retirement_prune_input_v1.hex"
    ));
    let query = PrunePeeringRetirement::decode(&cmd).unwrap().receipt;
    assert!(!restored.acknowledges_peering_retirement(query));
    assert!(restored.test_authorizes_peering_marker_deletion(query));
    assert_eq!(
        restored.test_replay_peering_prune(&cmd).unwrap(),
        (restored, false)
    );
    for predecessor in [
        include_str!("../testdata/state_v34_cpts_v1_snapshot_v1.hex"),
        include_str!("../testdata/state_v34_cpts_v1_snapshot_v1_with_routes.hex"),
        include_str!("../testdata/state_v34_cpts_v2_snapshot_v1_with_routes.hex"),
        include_str!("../testdata/state_v34_cpts_v2_snapshot_v1_no_source.hex"),
    ] {
        let bytes = crate::tests::frozen_hex_fixture(predecessor);
        assert!(matches!(
            crate::control_plane_command::decode_control_plane_snapshot(&bytes),
            Err(ControlPlaneError::Parse { message, .. })
                if message == "unsupported control-plane state version 34"
        ));
    }
    for previous in [
        include_str!("../testdata/state_v35_cpts_v4_snapshot_v1_acknowledged.hex"),
        include_str!("../testdata/state_v35_cpts_v4_snapshot_v1_deletion_authorized.hex"),
        include_str!("../testdata/state_v35_cpts_v4_snapshot_v1_no_source.hex"),
    ] {
        assert!(matches!(
            crate::control_plane_command::decode_control_plane_snapshot(&crate::tests::frozen_hex_fixture(previous)),
            Err(ControlPlaneError::Parse { message, .. }) if message == "unsupported control-plane state version 35"
        ));
    }
    let no_source = crate::tests::frozen_hex_fixture(include_str!(
        "../testdata/state_v36_cpts_v4_snapshot_v1_no_source.hex"
    ));
    assert!(matches!(
        crate::control_plane_command::decode_control_plane_snapshot(&no_source),
        Err(ControlPlaneError::Parse { message, .. })
            if message.contains("acknowledgement source route for PG 3 at epoch 5")
    ));
    for (contents, diagnostic) in [
        (
            format!("{valid}{field}"),
            "duplicate Peering retirement acknowledgement ledger",
        ),
        (
            format!("{base}peering_retirement_acknowledgements={empty}\n"),
            "canonical snapshot encoding",
        ),
        (
            format!(
                "{base}peering_retirement_acknowledgements={}\n",
                single.to_ascii_uppercase()
            ),
            "canonical snapshot encoding",
        ),
        (
            format!(
                "{base}peering_retirement_acknowledgements={}\n",
                "00".repeat(
                    PeeringRetirementAcknowledgements::max_candidate_ledger_bytes(
                        snapshot.pgs.len()
                    ) + 1
                )
            ),
            "exceeds PG bound",
        ),
        (
            valid.replacen("version=36\n", "version=33\n", 1),
            "unsupported control-plane state version 33",
        ),
    ] {
        let err = parse_snapshot(&contents).unwrap_err();
        assert!(err.to_string().contains(diagnostic), "{err}");
    }
    for predecessor in [
        include_str!("../testdata/peering_retirement_acknowledgement_ledgers_v2.hex"),
        include_str!("../testdata/peering_retirement_phased_ledgers_v3.hex"),
    ] {
        let hex = predecessor.lines().nth(1).unwrap();
        let text = format!("{base}peering_retirement_acknowledgements={hex}\n");
        assert!(
            matches!(parse_snapshot(&text), Err(ControlPlaneError::Parse { message, .. })
            if message == "invalid Peering retirement carrier: version")
        );
    }
}
