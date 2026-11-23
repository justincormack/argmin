// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Reclaim-root completion retains owners; no physical deletion is simulated.
use super::super::object::require_reclaim_retirement;
use super::*;
use crate::metadata_command::{
    MetadataCommandEnvelope, MetadataCommandPayload as P, ObjectPayloadReclaimCommand as R,
};
use crate::node_runtime::pg_store::PgStore;

fn prepare(pg: &PgStore, kind: u8) -> MetadataCommandEnvelope {
    let (_, command) = reclaim::setup(pg, kind, crate::VersionId::Null);
    assert!(
        require_reclaim_retirement(pg, &topology(), &command).is_err(),
        "root still present"
    );
    super::super::reclaim::apply_in_open_transaction(pg, &topology(), &command).unwrap();
    require_reclaim_retirement(pg, &topology(), &command).unwrap();
    command
}

#[test]
fn staging_reclaim_retirement_preserves_standard_and_multipart_custody_through_restart() {
    for kind in 0..5 {
        let dir = test_util::tempdir();
        let pg_id = fixture(StagingTarget::DirectPut).subject.object_pg.get();
        let pg = PgStore::open(dir.path(), pg_id).unwrap();
        let command = prepare(&pg, kind);
        let context = ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
        assert!(context.terminal_work().is_quiescent());
        let before = introduction::state(&pg);
        let changes = pg.conn.total_changes();
        context.require_slot_retirement_custody(&pg, 0).unwrap();
        assert_eq!(pg.conn.total_changes(), changes);
        pg.conn.execute_batch("COMMIT").unwrap();
        drop(pg);
        let pg = PgStore::open(dir.path(), pg_id).unwrap();
        assert!(context.require_slot_retirement_custody(&pg, 0).is_err());
        let snapshot = pg.command_build_snapshot().unwrap();
        context.require_slot_retirement_custody(&pg, 0).unwrap();
        snapshot.finish().unwrap();
        assert_eq!(pg.conn.total_changes(), 0);
        assert_eq!(introduction::state(&pg), before);
    }
}

#[test]
fn staging_reclaim_retirement_rejects_damaged_owners_after_root_removal() {
    for kind in 0..5 {
        for damage in [
            "DELETE FROM payload_staging_owners",
            "DELETE FROM payload_staging_windows WHERE window_index = 0",
            "DELETE FROM payload_staging_participants WHERE window_index = 0 AND shard_index = 0",
            "DELETE FROM payload_staging_resources WHERE role = 0",
            "UPDATE payload_staging_owners SET incarnation = incarnation + 1; UPDATE payload_staging_resources SET incarnation = incarnation + 1",
            "UPDATE payload_staging_owners SET lifecycle = 3",
            "DELETE FROM object_write_counters",
        ] {
            let dir = test_util::tempdir();
            let pg = PgStore::open(dir.path(), fixture(StagingTarget::DirectPut).subject.object_pg.get()).unwrap();
            let command = prepare(&pg, kind);
            pg.conn.execute_batch(damage).unwrap();
            let before = introduction::state(&pg);
            let changes = pg.conn.total_changes();
            assert!(require_reclaim_retirement(&pg, &topology(), &command).is_err(), "{kind}: {damage}");
            assert_eq!(pg.conn.total_changes(), changes);
            assert_eq!(introduction::state(&pg), before);
        }
    }
}

#[test]
fn staging_reclaim_retirement_rejects_crossed_command_manifest_and_claim_subject() {
    for kind in [0, 2, 4] {
        let dir = test_util::tempdir();
        let pg = PgStore::open(
            dir.path(),
            fixture(StagingTarget::DirectPut).subject.object_pg.get(),
        )
        .unwrap();
        let original = prepare(&pg, kind);
        let P::DeleteObjectPayloadReclaim(command) = original.payload() else {
            unreachable!()
        };
        for field in [
            "bucket",
            "key",
            "generation",
            "incarnation",
            "epoch",
            "claim",
            "token",
            "hash",
            "vid",
            "data-pg",
            "ec",
            "missing-segment",
        ] {
            let mut crossed = command.clone();
            match field {
                "bucket" => crossed.bucket = crate::tests::bucket_name("crossed"),
                "key" => crossed.key = crate::tests::object_key("crossed"),
                "generation" => crossed.generation_id = GenerationId::new(999).unwrap(),
                "incarnation" => crossed.reclaim_claim.bucket_incarnation_generation += 1,
                "epoch" => {
                    crossed.reclaim_claim.cluster_epoch =
                        ClusterEpoch::new(original.id().cluster_epoch().get() + 1).unwrap()
                }
                "claim" => crossed.reclaim_claim.claim_id.clear(),
                "token" => crossed.reclaim_claim.owner_token.clear(),
                _ => match &mut crossed.payload {
                    R::Segments(root) => {
                        let s = &mut root.segments[0];
                        match field {
                            "hash" => s.segment_okh[0] ^= 1,
                            "vid" => s.segment_vid = GenerationId::new(999).unwrap(),
                            "data-pg" => s.data_pg_id += 1,
                            "ec" => s.ec.m += 1,
                            "missing-segment" => {
                                root.segments.pop();
                            }
                            _ => unreachable!(),
                        }
                    }
                    R::Multipart(root) => {
                        let s = &mut root.parts[0].segments[0];
                        match field {
                            "hash" => s.segment_okh[0] ^= 1,
                            "vid" => s.segment_vid = GenerationId::new(999).unwrap(),
                            "data-pg" => s.data_pg_id += 1,
                            "ec" => s.ec.m += 1,
                            "missing-segment" => {
                                root.parts[0].segments.pop();
                            }
                            _ => unreachable!(),
                        }
                    }
                },
            }
            let crossed =
                MetadataCommandEnvelope::new(original.id(), P::DeleteObjectPayloadReclaim(crossed));
            let before = introduction::state(&pg);
            let changes = pg.conn.total_changes();
            assert!(
                require_reclaim_retirement(&pg, &topology(), &crossed).is_err(),
                "{kind}: {field}"
            );
            assert_eq!(pg.conn.total_changes(), changes);
            assert_eq!(introduction::state(&pg), before);
        }
    }
}
