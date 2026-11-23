// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only deletion custody checks; exact applied evidence and proof
//! release are exercised separately by the installed terminal matrices.
use super::super::object::require_deletion_retirement;
use super::*;
use crate::metadata_command::{
    DeleteObjectPayloadReclaimCommand, DeleteObjectVersionMode, DeleteObjectVersionTarget,
    MetadataCommandEnvelope, MetadataCommandPayload as P, ObjectPayloadReclaimClaimProof,
    ObjectPayloadReclaimCommand,
};
use crate::node_runtime::pg_store::PgStore;
use crate::VersionId;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Operation {
    Current,
    Version,
    NullMarker,
    NumberedMarker,
    DeleteMarker,
}

pub(super) fn setup(pg: &PgStore, kind: u8, operation: Operation) -> MetadataCommandEnvelope {
    let version = if operation == Operation::Version {
        VersionId::from_u64(42)
    } else {
        VersionId::Null
    };
    let owners = delete::source(pg, kind, version);
    let command = match operation {
        Operation::Current | Operation::Version => delete::command(
            pg,
            &owners[0],
            version,
            if operation == Operation::Current {
                DeleteObjectVersionMode::Current
            } else {
                DeleteObjectVersionMode::Specific
            },
        ),
        Operation::NullMarker | Operation::NumberedMarker => marker::command(
            pg,
            &owners[0],
            if operation == Operation::NullMarker {
                VersionId::Null
            } else {
                VersionId::from_u64(99)
            },
        ),
        Operation::DeleteMarker => {
            let marker = marker::command(pg, &owners[0], VersionId::from_u64(99));
            super::super::marker::apply_in_open_transaction(pg, &topology(), &marker).unwrap();
            delete::command(
                pg,
                &owners[0],
                VersionId::from_u64(99),
                DeleteObjectVersionMode::Specific,
            )
        }
    };
    let epoch = ClusterEpoch::new(10).unwrap();
    let mut payload = command.payload().clone();
    match &mut payload {
        P::DeleteObjectVersion(c) => c.bucket_write_reservation.cluster_epoch = epoch,
        P::InsertDeleteMarker(c) => c.bucket_write_reservation.cluster_epoch = epoch,
        _ => unreachable!(),
    }
    MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            epoch,
            command.id().pg_id(),
            MetadataCommandLogIndex::new(2).unwrap(),
        ),
        payload,
    )
}

fn apply(pg: &PgStore, command: &MetadataCommandEnvelope) {
    match command.payload() {
        P::DeleteObjectVersion(_) => delete::apply(pg, command).unwrap(),
        P::InsertDeleteMarker(_) => {
            super::super::marker::apply_in_open_transaction(pg, &topology(), command).unwrap()
        }
        _ => unreachable!(),
    }
}

fn reclaim(command: &MetadataCommandEnvelope) -> Option<&ObjectPayloadReclaimCommand> {
    match command.payload() {
        P::DeleteObjectVersion(c) => match &c.target {
            DeleteObjectVersionTarget::Live { payload, .. } => Some(payload),
            DeleteObjectVersionTarget::DeleteMarker { .. } => None,
        },
        P::InsertDeleteMarker(c) => c.stale_payload.as_ref(),
        _ => unreachable!(),
    }
}

fn complete_reclaim(pg: &PgStore, command: &MetadataCommandEnvelope) {
    let Some(payload) = reclaim(command) else {
        return;
    };
    let (bucket, key, generation) = match payload {
        ObjectPayloadReclaimCommand::Segments(r) => (&r.bucket, &r.key, r.generation_id),
        ObjectPayloadReclaimCommand::Multipart(r) => (&r.bucket, &r.key, r.generation_id),
    };
    let proof = command
        .payload()
        .primary_bucket_write_reservation_proof()
        .unwrap();
    let completion = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            command.id().cluster_epoch(),
            command.id().pg_id(),
            MetadataCommandLogIndex::new(3).unwrap(),
        ),
        P::DeleteObjectPayloadReclaim(Box::new(DeleteObjectPayloadReclaimCommand::new(
            bucket.clone(),
            key.clone(),
            generation,
            payload.clone(),
            ObjectPayloadReclaimClaimProof {
                bucket_incarnation_generation: proof.bucket_incarnation_generation,
                reclaim_kind: payload.kind(),
                claim_id: "retirement-claim".into(),
                owner_token: "retirement-owner".into(),
                cluster_epoch: command.id().cluster_epoch(),
            },
        ))),
    );
    super::super::reclaim::apply_in_open_transaction(pg, &topology(), &completion).unwrap();
}

#[test]
fn staging_deletion_retirement_exact_handoff_and_consumed_root_survive_restart() {
    for kind in 0..5 {
        for operation in [
            Operation::Current,
            Operation::Version,
            Operation::NullMarker,
            Operation::NumberedMarker,
            Operation::DeleteMarker,
        ] {
            let dir = test_util::tempdir();
            let pg_id = fixture(StagingTarget::DirectPut).subject.object_pg.get();
            let mut pg = PgStore::open(dir.path(), pg_id).unwrap();
            let command = setup(&pg, kind, operation);
            let context =
                ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
            assert_eq!(
                context.terminal_slot_work(),
                TerminalSlotWork::ObjectDeletion
            );
            assert_eq!(context.terminal_work().payload, TerminalPayloadWork::None);
            assert!(context.terminal_work().has_reservation_release());
            assert_eq!(
                context.terminal_work().durable_reclaim_handoff,
                reclaim(&command).is_some()
            );
            apply(&pg, &command);
            require_deletion_retirement(&pg, &topology(), &command).unwrap();
            for consumed in [false, true] {
                if consumed {
                    complete_reclaim(&pg, &command);
                }
                pg.conn.execute_batch("COMMIT").unwrap();
                drop(pg);
                let reopened = PgStore::open(dir.path(), pg_id).unwrap();
                reopened.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
                let before = introduction::state(&reopened);
                let changes = reopened.conn.total_changes();
                require_deletion_retirement(&reopened, &topology(), &command).unwrap();
                assert_eq!(introduction::state(&reopened), before);
                assert_eq!(reopened.conn.total_changes(), changes);
                // Rebind the local store for the next committed restart.
                pg = reopened;
            }
        }
    }
}

#[test]
fn staging_deletion_retirement_rejects_missing_or_crossed_reclaim_custody() {
    for kind in [0, 1, 2, 3, 4] {
        for operation in [
            Operation::Current,
            Operation::Version,
            Operation::NullMarker,
        ] {
            for consumed in [false, true] {
                for fault in [
                    "root",
                    "owner",
                    "resource",
                    "window",
                    "reference",
                    "high-water",
                ] {
                    if consumed && matches!(fault, "root" | "reference") {
                        continue;
                    }
                    if matches!(kind, 1 | 3) && fault == "reference" {
                        continue;
                    }
                    let dir = test_util::tempdir();
                    let pg = PgStore::open(
                        dir.path(),
                        fixture(StagingTarget::DirectPut).subject.object_pg.get(),
                    )
                    .unwrap();
                    let command = setup(&pg, kind, operation);
                    apply(&pg, &command);
                    if consumed {
                        complete_reclaim(&pg, &command);
                    }
                    require_deletion_retirement(&pg, &topology(), &command).unwrap();
                    let sql = match fault {
                        "root" => "DELETE FROM object_segments_reclaims; DELETE FROM multipart_reclaims",
                        "owner" => "DELETE FROM payload_staging_owners",
                        "resource" => "DELETE FROM payload_staging_resources WHERE role = 0",
                        "window" => "UPDATE payload_staging_windows SET segment_hash = zeroblob(16) WHERE window_index = 0; UPDATE payload_staging_references SET segment_hash = zeroblob(16) WHERE window_index = 0",
                        "reference" => "DELETE FROM payload_staging_references",
                        "high-water" => "DELETE FROM object_write_counters",
                        _ => unreachable!(),
                    };
                    pg.conn.execute_batch(sql).unwrap();
                    let before = introduction::state(&pg);
                    let changes = pg.conn.total_changes();
                    assert!(
                        require_deletion_retirement(&pg, &topology(), &command).is_err(),
                        "{kind} {operation:?} consumed={consumed} {fault}"
                    );
                    assert_eq!(introduction::state(&pg), before);
                    assert_eq!(pg.conn.total_changes(), changes);
                }
            }
        }
    }
}

#[test]
fn staging_deletion_retirement_rejects_crossed_command_proof_and_target() {
    for (kind, operation) in [2, 4].into_iter().flat_map(|kind| {
        [
            Operation::Current,
            Operation::Version,
            Operation::NullMarker,
            Operation::NumberedMarker,
            Operation::DeleteMarker,
        ]
        .into_iter()
        .map(move |operation| (kind, operation))
    }) {
        let dir = test_util::tempdir();
        let pg = PgStore::open(
            dir.path(),
            fixture(StagingTarget::DirectPut).subject.object_pg.get(),
        )
        .unwrap();
        let command = setup(&pg, kind, operation);
        apply(&pg, &command);
        require_deletion_retirement(&pg, &topology(), &command).unwrap();
        let before = introduction::state(&pg);
        let changes = pg.conn.total_changes();
        for field in [
            "operation",
            "bucket",
            "key",
            "epoch",
            "incarnation",
            "target",
            "mode",
            "layout",
        ] {
            let mut payload = command.payload().clone();
            let proof = match &mut payload {
                P::DeleteObjectVersion(c) => &mut c.bucket_write_reservation,
                P::InsertDeleteMarker(c) => &mut c.bucket_write_reservation,
                _ => unreachable!(),
            };
            match field {
                "operation" => proof.operation_kind = "put-object-direct-commit".into(),
                "bucket" => proof.bucket = crate::tests::bucket_name("crossed"),
                "key" => proof.target_context = Some("crossed".into()),
                "epoch" => proof.cluster_epoch = ClusterEpoch::new(11).unwrap(),
                "incarnation" => proof.bucket_incarnation_generation = 0,
                "mode" => match &mut payload {
                    P::DeleteObjectVersion(c) => {
                        c.mode = match c.mode {
                            DeleteObjectVersionMode::Current => DeleteObjectVersionMode::Specific,
                            DeleteObjectVersionMode::Specific => DeleteObjectVersionMode::Current,
                        }
                    }
                    _ => continue,
                },
                "layout" => match &mut payload {
                    P::DeleteObjectVersion(c) => match &mut c.target {
                        DeleteObjectVersionTarget::Live { layout, .. } => {
                            *layout = crate::ObjectLayout::MultipartManifest {
                                parts_count: std::num::NonZeroU32::new(match layout {
                                    crate::ObjectLayout::Standard => 1,
                                    crate::ObjectLayout::MultipartManifest { parts_count } => {
                                        parts_count.get() + 1
                                    }
                                })
                                .unwrap(),
                            };
                        }
                        _ => continue,
                    },
                    _ => continue,
                },
                "target" => match &mut payload {
                    P::DeleteObjectVersion(c) => match &mut c.target {
                        DeleteObjectVersionTarget::Live { generation_id, .. } => {
                            *generation_id = GenerationId::new(999).unwrap()
                        }
                        DeleteObjectVersionTarget::DeleteMarker { .. } => {
                            c.mode = DeleteObjectVersionMode::Current
                        }
                    },
                    P::InsertDeleteMarker(c) if c.stale_payload.is_some() => {
                        c.version_id = VersionId::from_u64(99)
                    }
                    // A marker without displaced payload has no independent
                    // retained target to cross; Applied evidence binds it.
                    P::InsertDeleteMarker(_) => continue,
                    _ => unreachable!(),
                },
                _ => unreachable!(),
            }
            let crossed = MetadataCommandEnvelope::new(command.id(), payload);
            assert!(
                require_deletion_retirement(&pg, &topology(), &crossed).is_err(),
                "{operation:?} {field}"
            );
            if matches!(field, "operation" | "bucket" | "key" | "epoch" | "mode") {
                let context =
                    ContextualCommand::decode_field(crossed, &[1, 0, 0], &topology()).unwrap();
                assert_eq!(context.terminal_slot_work(), TerminalSlotWork::Gated);
            }
        }
        assert_eq!(introduction::state(&pg), before);
        assert_eq!(pg.conn.total_changes(), changes);
    }
}
