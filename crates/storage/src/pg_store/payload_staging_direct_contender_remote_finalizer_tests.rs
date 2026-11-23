// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Installed Unix/TLS discovery of an already-pending source-bearing cleanup.
//! The abandoned part is empty (metadata-only); the waiting PUT has real
//! encrypted shards. Remote abandonment preparation is not exercised here.
use super::*;
use crate::node_runtime::pg_store::payload_staging::abandonment::source::PartFinalizationSource;
use crate::node_runtime::traits::{DurableBucketWriteReservationAcquire, PgMetadataStore};

pub(super) fn install_cleanup(f: &fanout_mixed::Mixed) -> (ContextualCommand, StagingOwnerRecord) {
    let (creation, template, creation_proof) = contender_terminal::creation(f, false);
    let encoded = creation.encode_command().unwrap();
    for member in 0..5 {
        let node = f.node(NodeId::new(member));
        let pg = node.get_pg(creation.id().pg_id().get()).unwrap();
        pg.apply_complete_metadata_command_and_record(member, &encoded, &topology())
            .unwrap();
    }
    let node = f.node(NodeId::new(4));
    let pg = node.get_pg(creation.id().pg_id().get()).unwrap();
    let read = pg.command_build_snapshot().unwrap();
    let owner = sql::load(
        &pg.conn,
        creation.id().pg_id(),
        &template.subject.id.attempt,
    )
    .unwrap()
    .unwrap();
    let raw = part::command(&pg, &owner);
    let MetadataCommandPayload::CommitStreamPart(mut part) = raw.payload().clone() else {
        unreachable!()
    };
    part.bucket_write_reservation.cluster_epoch = creation.id().cluster_epoch();
    part.part.placement_cluster_epoch = creation.id().cluster_epoch();
    let proof = part.bucket_write_reservation.clone();
    let source = crate::metadata_command::MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            creation.id().cluster_epoch(),
            creation.id().pg_id(),
            crate::metadata_command::MetadataCommandLogIndex::new(
                creation.id().log_index().get() + 1,
            )
            .unwrap(),
        ),
        MetadataCommandPayload::CommitStreamPart(part),
    );
    let cleanup = ContextualCommand::abandoned_part(
        PartFinalizationSource::capture_for_test(&source)
            .unwrap()
            .bind_cleanup(abandonment::cleanup(&pg, &owner, &source), &topology())
            .unwrap(),
        &topology(),
    )
    .unwrap();
    read.finish().unwrap();
    drop(pg);
    {
        let pg = node
            .get_pg(topology().bucket_pg_for(&proof.bucket))
            .unwrap();
        let record = pg
            .durable_bucket_write_reservations(&creation_proof.bucket)
            .unwrap()
            .into_iter()
            .find(|record| creation_proof.matches_record(record))
            .unwrap();
        pg.release_durable_bucket_write_reservation(&record)
            .unwrap();
        let record = pg
            .acquire_durable_bucket_write_reservation(DurableBucketWriteReservationAcquire {
                name: &proof.bucket,
                reservation_id: &proof.reservation_id,
                owner_token: &proof.owner_token,
                cluster_epoch: proof.cluster_epoch,
                operation_kind: &proof.operation_kind,
                created_at: proof.created_at,
                lease_deadline: proof.lease_deadline,
                target_context: proof.target_context.as_deref(),
            })
            .unwrap();
        assert!(proof.matches_record(&record));
    }
    let source_context = abandonment::source_context(&source);
    let source = source_context.encode_command().unwrap();
    for member in 0..5 {
        let node = f.node(NodeId::new(member));
        let pg = node.get_pg(creation.id().pg_id().get()).unwrap();
        pg.test_record_complete_command_abandoned(member, &source)
            .unwrap();
        // The owner-local tombstone seam invalidates prefix evidence. Model
        // normal startup validation before remote discovery, rather than
        // bypassing the witness's settled-prefix requirement.
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(member)),
            &topology(),
        )
        .unwrap();
    }
    let pg = node.get_pg(creation.id().pg_id().get()).unwrap();
    let encoded = cleanup.encode_command().unwrap();
    let copy =
        ContextualCommand::decode_command(encoded.bytes(), encoded.checksum_crc64(), &topology())
            .unwrap();
    complete_pending::install(&mut copy.into_submission(), &pg).unwrap();
    let mut expected = owner;
    expected.resources.finalization = ResourceResponsibility::ReleaseDue(
        StagingBucketResource::capture(&proof, PgId::new(topology().bucket_pg_for(&proof.bucket))),
    );
    (cleanup, expected)
}

pub(super) fn assert_custody(
    f: &fanout_mixed::Mixed,
    cleanup: &ContextualCommand,
    original: &StagingOwnerRecord,
) {
    for member in 0..5 {
        let node = f.node(NodeId::new(member));
        let pg = node.get_pg(cleanup.id().pg_id().get()).unwrap();
        let read = pg.command_build_snapshot().unwrap();
        let owner = sql::load(&pg.conn, cleanup.id().pg_id(), &original.subject.id.attempt)
            .unwrap()
            .unwrap();
        assert_eq!(
            owner.lifecycle,
            StagingLifecycle::Retiring(StagingRetirement::Unpublished)
        );
        assert_eq!(owner.windows, original.windows);
        assert!(owner.references.is_empty());
        assert_eq!(
            owner.resources.finalization,
            original.resources.finalization
        );
        read.finish().unwrap();
    }
}

#[test]
fn staging_direct_contender_remote_finalizer_unix_tls_preserves_custody_and_exact_retries() {
    for case in [
        "none",
        "release",
        "retire",
        "successor",
        "expired",
        "budget",
        "driver-marker",
        "driver-witness",
        "driver-primary",
        "driver-release",
        "driver-retire",
    ] {
        super::encrypted_request_case(false, Some(&format!("terminal-finalizer-{case}")));
    }
}
