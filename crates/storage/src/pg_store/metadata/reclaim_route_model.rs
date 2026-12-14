// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;
use proptest::test_runner::{Config as ProptestConfig, TestCaseResult};
use std::collections::BTreeSet;

fn check_route_owners(
    store: &PgStore,
    placements: &[(ClusterEpoch, PgId); 2],
    root_exists: bool,
    pending_exists: bool,
) -> TestCaseResult {
    let topology = PgTopology::new(&[7, 8, 9]).unwrap();
    let references = store
        .cluster_map_history_route_references(&topology)
        .unwrap();
    let actual = references
        .iter()
        .filter(|reference| reference.pg_id().get() != 7)
        .collect::<BTreeSet<_>>();
    let mut expected = BTreeSet::new();
    for &(epoch, pg_id) in placements {
        if root_exists {
            expected.insert(PgClusterMapHistoryRouteReference::new(
                PgClusterMapHistoryRouteReferenceKind::LivePlacement,
                epoch,
                pg_id,
            ));
        }
        if pending_exists {
            expected.insert(PgClusterMapHistoryRouteReference::new(
                PgClusterMapHistoryRouteReferenceKind::MetadataCommandResource,
                epoch,
                pg_id,
            ));
        }
    }
    prop_assert_eq!(
        actual,
        expected,
        "root={}, pending={}",
        root_exists,
        pending_exists
    );
    let oldest = placements.iter().map(|(epoch, _)| *epoch).min();
    let summary = store.cluster_map_history_reference_summary().unwrap();
    prop_assert_eq!(
        summary.oldest_live_placement_epoch,
        root_exists.then_some(oldest).flatten()
    );
    prop_assert_eq!(
        summary.oldest_metadata_command_resource_epoch,
        pending_exists.then_some(oldest).flatten()
    );
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn prop_reclaim_route_custody_survives_root_removal_and_reopen(
        multipart in any::<bool>(),
        first_epoch in 1_u64..5,
        second_epoch in 1_u64..5,
        second_pg in 8_u32..10,
        reopen_before_root_removal in any::<bool>(),
    ) {
        let tmp = test_util::tempdir();
        let mut store = PgStore::open(tmp.path(), 7).unwrap();
        let bucket = trusted_bucket_name("reclaim-route-model");
        let key = trusted_object_key("object");
        let generation_id = GenerationId::new(11).unwrap();
        let placements = [
            (ClusterEpoch::new(first_epoch).unwrap(), PgId::new(8)),
            (ClusterEpoch::new(second_epoch).unwrap(), PgId::new(second_pg)),
        ];
        let kind = if multipart {
            ObjectPayloadReclaimKind::Multipart
        } else {
            ObjectPayloadReclaimKind::ObjectSegments
        };
        let payload = if multipart {
            let reclaim = MultipartReclaimRecord {
                bucket: bucket.clone(),
                key: key.clone(),
                generation_id,
                created_at: 1,
                parts: placements.iter().enumerate().map(|(index, &(epoch, pg_id))| {
                    let part_number = index as u32 + 1;
                    MultipartReclaimPartRecord {
                        part_number,
                        segments: vec![MultipartReclaimPartSegmentRecord {
                            part_number,
                            segment_index: 0,
                            segment_okh: [index as u8 + 1; 16],
                            segment_vid: GenerationId::new(index as u64 + 12).unwrap(),
                            data_pg_id: pg_id.get(),
                            placement_cluster_epoch: epoch,
                            ec: EcShape { k: 2, m: 1 },
                        }],
                    }
                }).collect(),
            };
            store.put_multipart_reclaim(&reclaim).unwrap();
            ObjectPayloadReclaimCommand::Multipart(reclaim)
        } else {
            let reclaim = ObjectSegmentsReclaimRecord {
                bucket: bucket.clone(),
                key: key.clone(),
                generation_id,
                created_at: 1,
                segments: placements.iter().enumerate().map(|(index, &(epoch, pg_id))| {
                    ObjectSegmentsReclaimSegmentRecord {
                        segment_index: index as u32,
                        segment_okh: [index as u8 + 1; 16],
                        segment_vid: GenerationId::new(index as u64 + 12).unwrap(),
                        data_pg_id: pg_id.get(),
                        placement_cluster_epoch: epoch,
                        ec: EcShape { k: 2, m: 1 },
                    }
                }).collect(),
            };
            store.put_object_segments_reclaim(&reclaim).unwrap();
            ObjectPayloadReclaimCommand::Segments(reclaim)
        };
        check_route_owners(&store, &placements, true, false)?;

        let command_epoch = ClusterEpoch::new(5).unwrap();
        let command = MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                command_epoch,
                PgId::new(7),
                MetadataCommandLogIndex::new(1).unwrap(),
            ),
            MetadataCommandPayload::DeleteObjectPayloadReclaim(Box::new(
                crate::metadata_command::DeleteObjectPayloadReclaimCommand::new(
                    bucket.clone(),
                    key.clone(),
                    generation_id,
                    payload,
                    crate::metadata_command::ObjectPayloadReclaimClaimProof {
                        bucket_incarnation_generation: 1,
                        reclaim_kind: kind,
                        claim_id: "claim".into(),
                        owner_token: "owner".into(),
                        cluster_epoch: command_epoch,
                    },
                ),
            )),
        );
        store.try_insert_pending_metadata_command_slot(0, &command, Some(&bucket)).unwrap();
        check_route_owners(&store, &placements, true, true)?;
        if reopen_before_root_removal {
            drop(store);
            store = PgStore::open(tmp.path(), 7).unwrap();
            check_route_owners(&store, &placements, true, true)?;
        }
        if multipart {
            store.delete_multipart_reclaim(&bucket, &key, generation_id).unwrap();
        } else {
            store.delete_object_segments_reclaim(&bucket, &key, generation_id).unwrap();
        }
        check_route_owners(&store, &placements, false, true)?;
        drop(store);
        let store = PgStore::open(tmp.path(), 7).unwrap();
        check_route_owners(&store, &placements, false, true)?;
        let early_retirement_blocked = matches!(
            store.remove_pending_metadata_command_slot(0, &command),
            Err(StoreError::MetadataCommandTerminalEntryPending { .. })
        );
        prop_assert!(early_retirement_blocked);
        check_route_owners(&store, &placements, false, true)?;
        store.record_metadata_command_applied(0, &command).unwrap();
        prop_assert!(store.remove_pending_metadata_command_slot(0, &command).unwrap());
        check_route_owners(&store, &placements, false, false)?;
        drop(store);
        let store = PgStore::open(tmp.path(), 7).unwrap();
        check_route_owners(&store, &placements, false, false)?;
    }
}
