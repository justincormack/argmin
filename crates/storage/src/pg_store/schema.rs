// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

/// SQL schema definitions and initialization.
use rusqlite::Connection;

use crate::error::StoreError;

const CURRENT_PG_SCHEMA_VERSION: u32 = 22;

/// Per-PG shard tracking table.
const CREATE_SHARDS_TABLE: &str = "\
CREATE TABLE shards (
    shard_key       BLOB PRIMARY KEY,
    data_size       INTEGER NOT NULL,
    crc64_nvme      INTEGER NOT NULL,
    created_at      INTEGER NOT NULL,
    last_verified   INTEGER,
    status          INTEGER NOT NULL DEFAULT 0
) STRICT";

const CREATE_SHARD_WRITE_REVOCATIONS_TABLE: &str = "\
CREATE TABLE shard_write_revocations (
    shard_key BLOB PRIMARY KEY CHECK (length(shard_key) = 25),
    authority_valid_until_ms INTEGER NOT NULL CHECK (authority_valid_until_ms > 0)
) STRICT";

const CREATE_SHARD_WRITE_REVOCATIONS_EXPIRY_INDEX: &str = "\
CREATE INDEX shard_write_revocations_expiry ON shard_write_revocations (authority_valid_until_ms)";

/// Per-data-PG audit observations for apparent physical shard orphans.
///
/// These rows are non-authoritative telemetry. They must never be used as
/// deletion proof; they record only that one scan could not prove a durable
/// reference for a physical shard location.
const CREATE_SHARD_SCAVENGER_OBSERVATIONS_TABLE: &str = "\
CREATE TABLE shard_scavenger_observations (
    node_id             INTEGER NOT NULL CHECK (node_id >= 0),
    data_pg_id          INTEGER NOT NULL CHECK (data_pg_id >= 0),
    shard_index         INTEGER NOT NULL CHECK (shard_index >= 0 AND shard_index <= 255),
    shard_key           BLOB NOT NULL,
    first_seen_at       INTEGER NOT NULL CHECK (first_seen_at >= 0),
    last_seen_at        INTEGER NOT NULL CHECK (last_seen_at >= 0),
    observation_count   INTEGER NOT NULL CHECK (observation_count > 0),
    data_size           INTEGER CHECK (data_size IS NULL OR data_size >= 0),
    crc64_nvme          INTEGER,
    file_exists         INTEGER NOT NULL CHECK (file_exists IN (0, 1)),
    shard_row_exists    INTEGER NOT NULL CHECK (shard_row_exists IN (0, 1)),
    reason              INTEGER NOT NULL CHECK (reason IN (0, 1, 2, 3)),
    last_error          TEXT,
    resolved_at         INTEGER CHECK (resolved_at IS NULL OR resolved_at >= 0),
    PRIMARY KEY (node_id, data_pg_id, shard_index, shard_key)
) STRICT";

/// Durable repair queue for placed segment shards observed missing or corrupt.
const CREATE_PLACED_SEGMENT_SHARD_REPAIRS_TABLE: &str = "\
CREATE TABLE placed_segment_shard_repairs (
    data_pg_id          INTEGER NOT NULL CHECK (data_pg_id >= 0),
    segment_okh         BLOB NOT NULL CHECK (length(segment_okh) = 16),
    segment_vid         INTEGER NOT NULL CHECK (segment_vid > 0),
    stored_size         INTEGER NOT NULL CHECK (stored_size >= 0),
    segment_crc64       INTEGER NOT NULL,
    ec_k                INTEGER NOT NULL CHECK (ec_k > 0),
    ec_m                INTEGER NOT NULL CHECK (ec_m >= 0),
    shard_integrity     BLOB,
    shard_index         INTEGER NOT NULL CHECK (shard_index >= 0 AND shard_index <= 255),
    first_seen_at       INTEGER NOT NULL CHECK (first_seen_at >= 0),
    last_seen_at        INTEGER NOT NULL CHECK (last_seen_at >= 0),
    observation_count   INTEGER NOT NULL CHECK (observation_count > 0),
    claim_id            TEXT,
    owner_token         TEXT,
    cluster_epoch       INTEGER CHECK (cluster_epoch IS NULL OR cluster_epoch > 0),
    claimed_at          INTEGER CHECK (claimed_at IS NULL OR claimed_at >= 0),
    lease_deadline      INTEGER CHECK (lease_deadline IS NULL OR lease_deadline >= 0),
    attempt_count       INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_attempt_after  INTEGER NOT NULL DEFAULT 0 CHECK (next_attempt_after >= 0),
    last_error          TEXT,
    CHECK (
        (claim_id IS NULL AND owner_token IS NULL AND cluster_epoch IS NULL AND claimed_at IS NULL AND lease_deadline IS NULL)
        OR
        (claim_id IS NOT NULL AND owner_token IS NOT NULL AND cluster_epoch IS NOT NULL AND claimed_at IS NOT NULL AND lease_deadline IS NOT NULL)
    ),
    PRIMARY KEY (segment_okh, segment_vid, shard_index)
) STRICT";

/// Durable backfill queue for segment shard sets whose desired PG placement
/// differs from the historical placement used by existing segment metadata.
/// One source placement has at most one outstanding row; later desired-route
/// observations supersede it because execution always targets the current map.
const CREATE_PLACED_SEGMENT_SHARD_BACKFILLS_TABLE: &str = "\
CREATE TABLE placed_segment_shard_backfills (
    data_pg_id             INTEGER NOT NULL CHECK (data_pg_id >= 0),
    segment_okh            BLOB NOT NULL CHECK (length(segment_okh) = 16),
    segment_vid            INTEGER NOT NULL CHECK (segment_vid > 0),
    stored_size            INTEGER NOT NULL CHECK (stored_size >= 0),
    segment_crc64          INTEGER NOT NULL,
    ec_k                   INTEGER NOT NULL CHECK (ec_k > 0),
    ec_m                   INTEGER NOT NULL CHECK (ec_m >= 0),
    source_cluster_epoch   INTEGER NOT NULL CHECK (source_cluster_epoch > 0),
    desired_cluster_epoch  INTEGER NOT NULL CHECK (desired_cluster_epoch > 0),
    remaining_tolerance    INTEGER NOT NULL CHECK (remaining_tolerance >= 0),
    first_seen_at          INTEGER NOT NULL CHECK (first_seen_at >= 0),
    last_seen_at           INTEGER NOT NULL CHECK (last_seen_at >= 0),
    observation_count      INTEGER NOT NULL CHECK (observation_count > 0),
    claim_id               TEXT,
    owner_token            TEXT,
    cluster_epoch          INTEGER CHECK (cluster_epoch IS NULL OR cluster_epoch > 0),
    claimed_at             INTEGER CHECK (claimed_at IS NULL OR claimed_at >= 0),
    lease_deadline         INTEGER CHECK (lease_deadline IS NULL OR lease_deadline >= 0),
    attempt_count          INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_attempt_after     INTEGER NOT NULL DEFAULT 0 CHECK (next_attempt_after >= 0),
    last_error             TEXT,
    CHECK (source_cluster_epoch <= desired_cluster_epoch),
    CHECK (
        (claim_id IS NULL AND owner_token IS NULL AND cluster_epoch IS NULL AND claimed_at IS NULL AND lease_deadline IS NULL)
        OR
        (claim_id IS NOT NULL AND owner_token IS NOT NULL AND cluster_epoch IS NOT NULL AND claimed_at IS NOT NULL AND lease_deadline IS NOT NULL)
    ),
    PRIMARY KEY (data_pg_id, segment_okh, segment_vid, source_cluster_epoch)
) STRICT";

/// Per-PG object metadata table.
const CREATE_OBJECTS_TABLE: &str = "\
CREATE TABLE objects (
    bucket        TEXT NOT NULL,
    key           TEXT NOT NULL,
    version_id    INTEGER NOT NULL CHECK (version_id >= 0),
    write_sequence INTEGER NOT NULL CHECK (write_sequence > 0),
    generation_id INTEGER,
    size          INTEGER NOT NULL,
    etag          BLOB NOT NULL,
    etag_kind     INTEGER NOT NULL,
    last_modified INTEGER NOT NULL,
    storage_class INTEGER NOT NULL DEFAULT 0 CHECK (storage_class IN (0)),
    ec_k          INTEGER NOT NULL,
    ec_m          INTEGER NOT NULL,
    status        INTEGER NOT NULL DEFAULT 0,
    tags          TEXT,
    data_layout   INTEGER NOT NULL DEFAULT 0,
    parts_count   INTEGER,
    metadata_blob BLOB,
    system_metadata_blob BLOB,
    encryption_type INTEGER,
    encryption_state BLOB,
    owner_principal TEXT NOT NULL CHECK (length(owner_principal) BETWEEN 1 AND 256),
    owner_canonical_id TEXT NOT NULL CHECK (length(owner_canonical_id) IN (32, 64)),
    acl_grants TEXT NOT NULL DEFAULT 'ARGMIN-ACL-GRANTS/2
',
    public_read INTEGER NOT NULL DEFAULT 0 CHECK (public_read IN (0, 1)),
    object_lock_retention_mode INTEGER CHECK (
        object_lock_retention_mode IS NULL OR object_lock_retention_mode IN (0, 1)
    ),
    object_lock_retain_until_ms INTEGER CHECK (
        object_lock_retain_until_ms IS NULL OR object_lock_retain_until_ms > 0
    ),
    object_lock_legal_hold INTEGER NOT NULL DEFAULT 0 CHECK (object_lock_legal_hold IN (0, 1, 2)),
    multipart_completion_upload_id TEXT,
    multipart_completion_fingerprint BLOB,
    became_noncurrent_at INTEGER CHECK (
        became_noncurrent_at IS NULL OR became_noncurrent_at > 0
    ),
    CHECK (status IN (0, 1)),
    CHECK (etag_kind IN (0, 1)),
    CHECK (data_layout IN (0, 1)),
    CHECK (encryption_type IS NULL OR encryption_type IN (1, 2)),
    CHECK (
        (multipart_completion_upload_id IS NULL AND multipart_completion_fingerprint IS NULL)
        OR
        (status = 0
         AND multipart_completion_upload_id IS NOT NULL AND length(multipart_completion_upload_id) = 128
         AND multipart_completion_fingerprint IS NOT NULL AND length(multipart_completion_fingerprint) = 32)
    ),
    CHECK (
        (status = 0 AND (
            generation_id IS NOT NULL AND generation_id > 0 AND
            encryption_type IS NOT NULL AND encryption_type IN (1, 2) AND
            encryption_state IS NOT NULL AND
            ((data_layout = 0 AND parts_count IS NULL) OR
             (data_layout = 1 AND parts_count IS NOT NULL AND parts_count > 0))
        )) OR
        (status = 1 AND generation_id IS NULL AND data_layout = 0 AND parts_count IS NULL AND tags IS NULL AND metadata_blob IS NULL AND system_metadata_blob IS NULL
         AND size = 0 AND etag = X'' AND etag_kind = 0 AND storage_class = 0 AND ec_k = 0 AND ec_m = 0
         AND encryption_type IS NULL AND encryption_state IS NULL AND public_read = 0
         AND object_lock_retention_mode IS NULL AND object_lock_retain_until_ms IS NULL
         AND object_lock_legal_hold = 0 AND became_noncurrent_at IS NULL)
    ),
    PRIMARY KEY (bucket, key, version_id)
) STRICT";

/// Per-object-key durable version allocator.
const CREATE_OBJECT_VERSION_COUNTERS_TABLE: &str = "\
CREATE TABLE object_version_counters (
    bucket          TEXT NOT NULL,
    key             TEXT NOT NULL,
    next_version_id INTEGER NOT NULL CHECK (next_version_id > 0),
    PRIMARY KEY (bucket, key)
) STRICT";

/// Per-object-key durable write-order and payload-generation high-water fence.
///
/// The physical `max_committed_generation` name is retained as frozen schema
/// evidence. It is the high-water mark for every allocated generation, including
/// reservations that do not eventually commit.
const CREATE_OBJECT_WRITE_COUNTERS_TABLE: &str = "\
CREATE TABLE object_write_counters (
    bucket                    TEXT NOT NULL,
    key                       TEXT NOT NULL,
    next_write_sequence       INTEGER NOT NULL CHECK (next_write_sequence > 0),
    max_committed_generation  INTEGER CHECK (max_committed_generation IS NULL OR max_committed_generation > 0),
    PRIMARY KEY (bucket, key)
) STRICT";

/// In-progress multipart upload tracking table.
const CREATE_MULTIPART_UPLOADS_TABLE: &str = "\
CREATE TABLE multipart_uploads (
    upload_id        TEXT PRIMARY KEY,
    bucket           TEXT NOT NULL,
    key              TEXT NOT NULL,
    initiated_at     INTEGER NOT NULL,
    state            INTEGER NOT NULL DEFAULT 0,
    tags             TEXT,
    metadata_blob    BLOB NOT NULL,
    system_metadata_blob BLOB NOT NULL,
    owner_principal  TEXT NOT NULL CHECK (length(owner_principal) BETWEEN 1 AND 256),
    encryption_type  INTEGER NOT NULL CHECK (encryption_type IN (1, 2)),
    encryption_state BLOB NOT NULL,
    owner_canonical_id TEXT NOT NULL CHECK (length(owner_canonical_id) IN (32, 64)),
    initiator_principal TEXT NOT NULL CHECK (length(initiator_principal) BETWEEN 1 AND 256),
    initiator_canonical_id TEXT NOT NULL CHECK (length(initiator_canonical_id) IN (32, 64)),
    acl_grants TEXT NOT NULL DEFAULT 'ARGMIN-ACL-GRANTS/2
',
    public_read INTEGER NOT NULL DEFAULT 0 CHECK (public_read IN (0, 1)),
    object_generation_id INTEGER NOT NULL CHECK (object_generation_id > 0),
    initiated_object_kind INTEGER NOT NULL DEFAULT 0 CHECK (initiated_object_kind IN (0, 1, 2)),
    initiated_object_version_id INTEGER,
    initiated_object_generation_or_write_sequence INTEGER,
    listing_cluster_epoch INTEGER NOT NULL DEFAULT 1 CHECK (listing_cluster_epoch > 0),
    listing_log_index INTEGER NOT NULL DEFAULT 1 CHECK (listing_log_index > 0),
    object_lock_retention_mode INTEGER CHECK (
        object_lock_retention_mode IS NULL OR object_lock_retention_mode IN (0, 1)
    ),
    object_lock_retain_until_ms INTEGER CHECK (
        object_lock_retain_until_ms IS NULL OR object_lock_retain_until_ms > 0
    ),
    object_lock_legal_hold INTEGER NOT NULL DEFAULT 0 CHECK (object_lock_legal_hold IN (0, 1, 2)),
    checksum_algorithm INTEGER,
    checksum_type INTEGER,
    CHECK (
        (initiated_object_kind = 0 AND initiated_object_version_id IS NULL AND initiated_object_generation_or_write_sequence IS NULL)
        OR
        (initiated_object_kind = 1 AND initiated_object_version_id >= 0 AND initiated_object_generation_or_write_sequence > 0)
        OR
        (initiated_object_kind = 2 AND initiated_object_version_id >= 0 AND initiated_object_generation_or_write_sequence > 0)
    )
) STRICT";

/// Index for listing multipart uploads by bucket/key.
const CREATE_MPU_BUCKET_KEY_INDEX: &str = "\
CREATE INDEX idx_mpu_bucket_key \
    ON multipart_uploads (bucket, key, listing_cluster_epoch, listing_log_index, upload_id)";

/// In-progress multipart part tracking table.
const CREATE_MULTIPART_PARTS_TABLE: &str = "\
CREATE TABLE multipart_parts (
    upload_id        TEXT NOT NULL,
    part_number      INTEGER NOT NULL,
    generation       INTEGER NOT NULL,
    size             INTEGER NOT NULL,
    payload_crc64    INTEGER NOT NULL,
    etag             BLOB NOT NULL,
    etag_kind        INTEGER NOT NULL CHECK (etag_kind IN (0, 1)),
    part_vid         INTEGER NOT NULL CHECK (part_vid > 0),
    placement_cluster_epoch INTEGER NOT NULL CHECK (placement_cluster_epoch > 0),
    ec_k             INTEGER NOT NULL,
    ec_m             INTEGER NOT NULL,
    last_modified    INTEGER NOT NULL,
    checksum         BLOB,
    published_segment_cutoff INTEGER CHECK (published_segment_cutoff > 0),
    PRIMARY KEY (upload_id, part_number),
    FOREIGN KEY (upload_id) REFERENCES multipart_uploads(upload_id) ON DELETE CASCADE
) STRICT";

/// Committed multipart manifest table for completed objects.
const CREATE_OBJECT_PARTS_TABLE: &str = "\
CREATE TABLE object_parts (
    bucket           TEXT NOT NULL,
    key              TEXT NOT NULL,
    version_id       INTEGER NOT NULL CHECK (version_id >= 0),
    part_number      INTEGER NOT NULL,
    object_offset_start INTEGER NOT NULL,
    size             INTEGER NOT NULL,
    payload_crc64    INTEGER NOT NULL,
    etag             BLOB NOT NULL,
    etag_kind        INTEGER NOT NULL CHECK (etag_kind IN (0, 1)),
    part_vid         INTEGER NOT NULL CHECK (part_vid > 0),
    placement_cluster_epoch INTEGER NOT NULL CHECK (placement_cluster_epoch > 0),
    ec_k             INTEGER NOT NULL,
    ec_m             INTEGER NOT NULL,
    data_pg_id      INTEGER NOT NULL,
    checksum         BLOB,
    PRIMARY KEY (bucket, key, version_id, part_number)
) STRICT";

const CREATE_OBJECT_PARTS_OFFSET_INDEX: &str = "\
CREATE INDEX idx_object_parts_offset \
ON object_parts (bucket, key, version_id, object_offset_start, part_number)";

/// In-progress streaming upload session table.
const CREATE_STREAM_UPLOADS_TABLE: &str = "\
CREATE TABLE stream_uploads (
    session_id    TEXT PRIMARY KEY,
    bucket        TEXT NOT NULL,
    key           TEXT NOT NULL,
    op_kind       INTEGER NOT NULL,
    upload_id     TEXT,
    part_number   INTEGER,
    state         INTEGER NOT NULL DEFAULT 0,
    created_at    INTEGER NOT NULL,
    bucket_incarnation_generation INTEGER NOT NULL CHECK (bucket_incarnation_generation > 0),
    cleanup_after INTEGER CHECK (cleanup_after > 0),
    encryption_type INTEGER NOT NULL CHECK (encryption_type IN (1, 2)),
    encryption_state BLOB NOT NULL,
    next_segment_vid INTEGER NOT NULL DEFAULT 1 CHECK (next_segment_vid > 0),
    published_segment_cutoff INTEGER CHECK (published_segment_cutoff > 0),
    prepared_segment_index INTEGER CHECK (prepared_segment_index BETWEEN 0 AND 4294967295),
    prepared_segment_vid INTEGER CHECK (prepared_segment_vid > 0),
    prepared_data_pg_id INTEGER CHECK (prepared_data_pg_id BETWEEN 0 AND 4294967295),
    prepared_placement_cluster_epoch INTEGER CHECK (prepared_placement_cluster_epoch > 0),
    prepared_ec_k INTEGER CHECK (prepared_ec_k BETWEEN 1 AND 255),
    prepared_ec_m INTEGER CHECK (prepared_ec_m BETWEEN 0 AND 255),
    prepared_authority_valid_until_ms INTEGER CHECK (prepared_authority_valid_until_ms > 0),
    allocation_issuer_node INTEGER NOT NULL CHECK (allocation_issuer_node BETWEEN 0 AND 4294967295),
    allocation_issuer_lifetime BLOB NOT NULL CHECK (length(allocation_issuer_lifetime) = 16),
    allocation_epoch INTEGER NOT NULL CHECK (allocation_epoch > 0),
    allocation_ec_k INTEGER NOT NULL CHECK (allocation_ec_k BETWEEN 1 AND 255),
    allocation_ec_m INTEGER NOT NULL CHECK (allocation_ec_m BETWEEN 0 AND 255),
    bucket_write_reservation_id TEXT,
    bucket_write_owner_token TEXT,
    bucket_write_cluster_epoch INTEGER,
    bucket_write_execution_generation INTEGER,
    bucket_write_incarnation_generation INTEGER,
    bucket_write_operation_kind TEXT,
    bucket_write_created_at INTEGER,
    bucket_write_lease_deadline INTEGER,
    bucket_write_target_context TEXT,
    CHECK (allocation_ec_k + allocation_ec_m <= 256),
    CHECK (op_kind IN (0, 1)),
    CHECK (state IN (0, 1, 2, 3)),
    CHECK (
        (prepared_segment_index IS NULL AND prepared_segment_vid IS NULL AND prepared_data_pg_id IS NULL AND
         prepared_placement_cluster_epoch IS NULL AND prepared_ec_k IS NULL AND
         prepared_ec_m IS NULL AND prepared_authority_valid_until_ms IS NULL)
        OR
        (prepared_segment_index IS NOT NULL AND prepared_segment_vid IS NOT NULL AND prepared_data_pg_id IS NOT NULL AND
         prepared_placement_cluster_epoch IS NOT NULL AND prepared_ec_k IS NOT NULL AND
         prepared_ec_m IS NOT NULL AND prepared_ec_k + prepared_ec_m <= 256 AND
         next_segment_vid > prepared_segment_vid)
    ),
    CHECK (
        (
            bucket_write_reservation_id IS NULL AND
            bucket_write_owner_token IS NULL AND
            bucket_write_cluster_epoch IS NULL AND
            bucket_write_execution_generation IS NULL AND
            bucket_write_incarnation_generation IS NULL AND
            bucket_write_operation_kind IS NULL AND
            bucket_write_created_at IS NULL AND
            bucket_write_lease_deadline IS NULL AND
            bucket_write_target_context IS NULL
        ) OR (
            bucket_write_reservation_id IS NOT NULL AND
            bucket_write_owner_token IS NOT NULL AND
            bucket_write_cluster_epoch IS NOT NULL AND
            bucket_write_execution_generation IS NOT NULL AND
            bucket_write_incarnation_generation IS NOT NULL AND
            bucket_write_operation_kind IS NOT NULL AND
            bucket_write_created_at IS NOT NULL
        )
    ),
    CHECK (
        (op_kind = 0 AND upload_id IS NULL AND part_number IS NULL) OR
        (op_kind = 1 AND upload_id IS NOT NULL AND part_number BETWEEN 1 AND 10000)
    )
) STRICT";

/// Staging segment records for in-progress streaming sessions.
const CREATE_STREAM_UPLOAD_SEGMENTS_TABLE: &str = "\
CREATE TABLE stream_upload_segments (
    session_id    TEXT NOT NULL,
    segment_index INTEGER NOT NULL,
    size          INTEGER NOT NULL,
    segment_crc64 INTEGER NOT NULL,
    payload_crc64 INTEGER NOT NULL,
    segment_okh   BLOB NOT NULL,
    segment_vid   INTEGER NOT NULL CHECK (segment_vid > 0),
    data_pg_id   INTEGER NOT NULL,
    placement_cluster_epoch INTEGER NOT NULL CHECK (placement_cluster_epoch > 0),
    ec_k          INTEGER NOT NULL,
    ec_m          INTEGER NOT NULL,
    shard_integrity BLOB,
    PRIMARY KEY (session_id, segment_index),
    FOREIGN KEY (session_id) REFERENCES stream_uploads(session_id) ON DELETE CASCADE
) STRICT";

/// Committed object segments for normal PutObject.
const CREATE_STREAM_OBJECT_CHUNKS_TABLE: &str = "\
CREATE TABLE object_segments (
    bucket        TEXT NOT NULL,
    key           TEXT NOT NULL,
    version_id    INTEGER NOT NULL CHECK (version_id >= 0),
    segment_index INTEGER NOT NULL,
    size          INTEGER NOT NULL,
    segment_crc64 INTEGER NOT NULL,
    segment_okh   BLOB NOT NULL,
    segment_vid   INTEGER NOT NULL CHECK (segment_vid > 0),
    data_pg_id   INTEGER NOT NULL,
    placement_cluster_epoch INTEGER NOT NULL CHECK (placement_cluster_epoch > 0),
    ec_k          INTEGER NOT NULL,
    ec_m          INTEGER NOT NULL,
    shard_integrity BLOB,
    PRIMARY KEY (bucket, key, version_id, segment_index)
) STRICT";

/// Durable reclaim queue for standard segmented payload generations.
const CREATE_CHUNK_MANIFEST_RECLAIMS_TABLE: &str = "\
CREATE TABLE object_segments_reclaims (
    bucket        TEXT NOT NULL,
    key           TEXT NOT NULL,
    generation_id INTEGER NOT NULL CHECK (generation_id > 0),
    created_at    INTEGER NOT NULL,
    PRIMARY KEY (bucket, key, generation_id)
) STRICT";

/// Child segment rows for standard segmented reclaim generations.
const CREATE_CHUNK_MANIFEST_RECLAIM_CHUNKS_TABLE: &str = "\
CREATE TABLE object_segment_reclaim_segments (
    bucket        TEXT NOT NULL,
    key           TEXT NOT NULL,
    generation_id INTEGER NOT NULL CHECK (generation_id > 0),
    segment_index   INTEGER NOT NULL,
    segment_okh     BLOB NOT NULL,
    segment_vid     INTEGER NOT NULL CHECK (segment_vid > 0),
    data_pg_id   INTEGER NOT NULL,
    placement_cluster_epoch INTEGER NOT NULL CHECK (placement_cluster_epoch > 0),
    ec_k          INTEGER NOT NULL,
    ec_m          INTEGER NOT NULL,
    PRIMARY KEY (bucket, key, generation_id, segment_index),
    FOREIGN KEY (bucket, key, generation_id)
        REFERENCES object_segments_reclaims(bucket, key, generation_id)
        ON DELETE CASCADE
) STRICT";

/// Durable object payload generation reservations for in-flight PutObject writes.
const CREATE_OBJECT_GENERATION_RESERVATIONS_TABLE: &str = "\
CREATE TABLE object_generation_reservations (
    reservation_id TEXT PRIMARY KEY,
    bucket         TEXT NOT NULL,
    key            TEXT NOT NULL,
    generation_id  INTEGER NOT NULL CHECK (generation_id > 0),
    created_at     INTEGER NOT NULL,
    direct_put_staging BLOB,
    UNIQUE (bucket, key, generation_id)
) STRICT";

const CREATE_DIRECT_PUT_STAGING_RESERVATIONS_INDEX: &str = "\
CREATE INDEX idx_direct_put_staging_reservations ON object_generation_reservations (reservation_id) WHERE direct_put_staging IS NOT NULL";

/// Durable reclaim queue for multipart payload generations.
const CREATE_MULTIPART_RECLAIMS_TABLE: &str = "\
CREATE TABLE multipart_reclaims (
    bucket        TEXT NOT NULL,
    key           TEXT NOT NULL,
    generation_id INTEGER NOT NULL CHECK (generation_id > 0),
    created_at    INTEGER NOT NULL,
    PRIMARY KEY (bucket, key, generation_id)
) STRICT";

/// Per-part reclaim rows for multipart payload generations.
const CREATE_MULTIPART_RECLAIM_PARTS_TABLE: &str = "\
CREATE TABLE multipart_reclaim_parts (
    bucket        TEXT NOT NULL,
    key           TEXT NOT NULL,
    generation_id INTEGER NOT NULL CHECK (generation_id > 0),
    part_number   INTEGER NOT NULL,
    PRIMARY KEY (bucket, key, generation_id, part_number),
    FOREIGN KEY (bucket, key, generation_id)
        REFERENCES multipart_reclaims(bucket, key, generation_id)
        ON DELETE CASCADE
) STRICT";

/// Child segment rows for streamed multipart part reclaim generations.
const CREATE_MULTIPART_RECLAIM_PART_CHUNKS_TABLE: &str = "\
CREATE TABLE multipart_reclaim_part_segments (
    bucket        TEXT NOT NULL,
    key           TEXT NOT NULL,
    generation_id INTEGER NOT NULL CHECK (generation_id > 0),
    part_number   INTEGER NOT NULL,
    segment_index   INTEGER NOT NULL,
    segment_okh     BLOB NOT NULL,
    segment_vid     INTEGER NOT NULL CHECK (segment_vid > 0),
    data_pg_id   INTEGER NOT NULL,
    placement_cluster_epoch INTEGER NOT NULL CHECK (placement_cluster_epoch > 0),
    ec_k          INTEGER NOT NULL,
    ec_m          INTEGER NOT NULL,
    PRIMARY KEY (bucket, key, generation_id, part_number, segment_index),
    FOREIGN KEY (bucket, key, generation_id, part_number)
        REFERENCES multipart_reclaim_parts(bucket, key, generation_id, part_number)
        ON DELETE CASCADE
) STRICT";

/// Durable object payload reclaim worker claim.
const CREATE_OBJECT_PAYLOAD_RECLAIM_CLAIMS_TABLE: &str = "\
CREATE TABLE object_payload_reclaim_claims (
    singleton       INTEGER PRIMARY KEY CHECK (singleton = 0),
    bucket          TEXT NOT NULL,
    bucket_incarnation_generation INTEGER NOT NULL CHECK (bucket_incarnation_generation >= 0),
    key             TEXT NOT NULL,
    generation_id   INTEGER NOT NULL CHECK (generation_id > 0),
    reclaim_kind    INTEGER NOT NULL CHECK (reclaim_kind IN (0, 1)),
    claim_id        TEXT NOT NULL CHECK (length(claim_id) BETWEEN 1 AND 256),
    owner_token     TEXT NOT NULL CHECK (length(owner_token) BETWEEN 1 AND 256),
    cluster_epoch   INTEGER NOT NULL CHECK (cluster_epoch > 0),
    pg_id           INTEGER NOT NULL CHECK (pg_id >= 0),
    claimed_at      INTEGER NOT NULL CHECK (claimed_at >= 0),
    lease_deadline  INTEGER CHECK (lease_deadline IS NULL OR lease_deadline >= 0),
    attempt_count   INTEGER NOT NULL CHECK (attempt_count >= 0),
    last_error      TEXT
) STRICT";

/// Durable bucket delete finalizer worker claim.
const CREATE_BUCKET_DELETE_FINALIZE_CLAIMS_TABLE: &str = "\
CREATE TABLE bucket_delete_finalize_claims (
    bucket          TEXT NOT NULL,
    bucket_incarnation_generation INTEGER NOT NULL CHECK (bucket_incarnation_generation >= 0),
    claim_id        TEXT NOT NULL CHECK (length(claim_id) BETWEEN 1 AND 256),
    owner_token     TEXT NOT NULL CHECK (length(owner_token) BETWEEN 1 AND 256),
    cluster_epoch   INTEGER NOT NULL CHECK (cluster_epoch > 0),
    pg_id           INTEGER NOT NULL CHECK (pg_id >= 0),
    claimed_at      INTEGER NOT NULL CHECK (claimed_at >= 0),
    lease_deadline  INTEGER CHECK (lease_deadline IS NULL OR lease_deadline >= 0),
    attempt_count   INTEGER NOT NULL CHECK (attempt_count >= 0),
    last_error      TEXT,
    PRIMARY KEY (bucket, bucket_incarnation_generation),
    FOREIGN KEY (bucket) REFERENCES buckets(name) ON DELETE CASCADE
) STRICT";

/// Durable lifecycle sweep worker claims, keyed by bucket incarnation.
const CREATE_LIFECYCLE_SWEEP_CLAIMS_TABLE: &str = "\
CREATE TABLE lifecycle_sweep_claims (
    bucket          TEXT NOT NULL,
    bucket_incarnation_generation INTEGER NOT NULL CHECK (bucket_incarnation_generation >= 0),
    claim_id        TEXT NOT NULL CHECK (length(claim_id) BETWEEN 1 AND 256),
    owner_token     TEXT NOT NULL CHECK (length(owner_token) BETWEEN 1 AND 256),
    cluster_epoch   INTEGER NOT NULL CHECK (cluster_epoch > 0),
    pg_id           INTEGER NOT NULL CHECK (pg_id >= 0),
    claimed_at      INTEGER NOT NULL CHECK (claimed_at >= 0),
    heartbeat_at    INTEGER NOT NULL CHECK (heartbeat_at >= 0),
    lease_deadline  INTEGER CHECK (lease_deadline IS NULL OR lease_deadline >= 0),
    attempt_count   INTEGER NOT NULL CHECK (attempt_count >= 0),
    last_error      TEXT,
    PRIMARY KEY (bucket, bucket_incarnation_generation),
    FOREIGN KEY (bucket) REFERENCES buckets(name) ON DELETE CASCADE
) STRICT";

/// Committed multipart part segments.
const CREATE_MULTIPART_PART_CHUNKS_TABLE: &str = "\
CREATE TABLE multipart_part_segments (
    bucket        TEXT NOT NULL,
    key           TEXT NOT NULL,
    upload_id     TEXT NOT NULL,
    version_id    INTEGER NOT NULL,
    part_number   INTEGER NOT NULL,
    segment_index INTEGER NOT NULL,
    size          INTEGER NOT NULL,
    segment_crc64 INTEGER NOT NULL,
    segment_okh   BLOB NOT NULL,
    segment_vid   INTEGER NOT NULL CHECK (segment_vid > 0),
    data_pg_id   INTEGER NOT NULL,
    placement_cluster_epoch INTEGER NOT NULL CHECK (placement_cluster_epoch > 0),
    ec_k          INTEGER NOT NULL,
    ec_m          INTEGER NOT NULL,
    shard_integrity BLOB,
    PRIMARY KEY (bucket, key, upload_id, part_number, segment_index)
) STRICT";

/// Index for reading multipart part segments by version_id after completion.
const CREATE_MULTIPART_PART_CHUNKS_VERSION_INDEX: &str = "\
CREATE INDEX idx_mpc_version \
ON multipart_part_segments (bucket, key, version_id, part_number)";

/// Index for list operations: bucket + key ordering.
const CREATE_OBJECTS_LIST_INDEX: &str = "\
CREATE INDEX idx_objects_list ON objects (bucket, key)";

/// Index for version queries: bucket + key + version_id descending for fast latest-version lookup.
const CREATE_OBJECTS_VERSIONS_INDEX: &str = "\
CREATE INDEX idx_objects_versions ON objects (bucket, key, version_id DESC)";

/// Index for current-object and version ordering queries.
const CREATE_OBJECTS_WRITE_SEQUENCE_INDEX: &str = "\
CREATE INDEX idx_objects_write_sequence ON objects (bucket, key, write_sequence DESC)";

const CREATE_OBJECTS_MULTIPART_COMPLETION_UPLOAD_INDEX: &str = "\
CREATE UNIQUE INDEX idx_objects_multipart_completion_upload \
ON objects (multipart_completion_upload_id) WHERE multipart_completion_upload_id IS NOT NULL";

/// Bucket metadata table.
const CREATE_BUCKETS_TABLE: &str = "\
CREATE TABLE buckets (
    name             TEXT PRIMARY KEY,
    owner_principal  TEXT NOT NULL CHECK (length(owner_principal) BETWEEN 1 AND 256),
    owner_canonical_id TEXT NOT NULL CHECK (length(owner_canonical_id) IN (32, 64)),
    created_at       INTEGER NOT NULL,
    region           INTEGER NOT NULL DEFAULT 0,
    state            INTEGER NOT NULL DEFAULT 0 CHECK (state IN (0, 1)),
    versioning       INTEGER NOT NULL DEFAULT 0 CHECK (versioning IN (0, 1, 2)),
    acl_grants       TEXT NOT NULL DEFAULT 'ARGMIN-ACL-GRANTS/2
',
    public_read      INTEGER NOT NULL DEFAULT 0 CHECK (public_read IN (0, 1)),
    public_write     INTEGER NOT NULL DEFAULT 0 CHECK (public_write IN (0, 1)),
    public_access_block_present INTEGER NOT NULL DEFAULT 0 CHECK (public_access_block_present IN (0, 1)),
    public_access_block_block_public_acls INTEGER NOT NULL DEFAULT 0 CHECK (public_access_block_block_public_acls IN (0, 1)),
    public_access_block_ignore_public_acls INTEGER NOT NULL DEFAULT 0 CHECK (public_access_block_ignore_public_acls IN (0, 1)),
    public_access_block_block_public_policy INTEGER NOT NULL DEFAULT 0 CHECK (public_access_block_block_public_policy IN (0, 1)),
    public_access_block_restrict_public_buckets INTEGER NOT NULL DEFAULT 0 CHECK (public_access_block_restrict_public_buckets IN (0, 1)),
    ownership_controls_mode INTEGER CHECK (ownership_controls_mode IN (0, 1, 2)),
    bucket_policy_public INTEGER NOT NULL DEFAULT 0 CHECK (bucket_policy_public IN (0, 1)),
    bucket_policy_generation INTEGER NOT NULL DEFAULT 0 CHECK (bucket_policy_generation >= 0),
    bucket_lifecycle_generation INTEGER NOT NULL DEFAULT 0 CHECK (bucket_lifecycle_generation >= 0),
    bucket_execution_generation INTEGER NOT NULL DEFAULT 0 CHECK (bucket_execution_generation >= 0),
    bucket_incarnation_generation INTEGER NOT NULL DEFAULT 0 CHECK (bucket_incarnation_generation >= 0),
    multipart_upload_id_key BLOB NOT NULL CHECK (length(multipart_upload_id_key) = 32),
    multipart_completion_barrier_sequence INTEGER NOT NULL DEFAULT 0 CHECK (multipart_completion_barrier_sequence >= 0),
    bucket_abac_enabled INTEGER NOT NULL DEFAULT 0 CHECK (bucket_abac_enabled IN (0, 1)),
    default_encryption_type INTEGER CHECK (
        default_encryption_type IS NULL OR default_encryption_type IN (1)
    ),
    sse_c_blocked    INTEGER NOT NULL DEFAULT 1 CHECK (sse_c_blocked IN (0, 1)),
    object_lock_enabled INTEGER NOT NULL DEFAULT 0 CHECK (object_lock_enabled IN (0, 1)),
    object_lock_default_mode INTEGER CHECK (
        object_lock_default_mode IS NULL OR object_lock_default_mode IN (0, 1)
    ),
    object_lock_default_days INTEGER CHECK (
        object_lock_default_days IS NULL OR object_lock_default_days > 0
    ),
    object_lock_default_years INTEGER CHECK (
        object_lock_default_years IS NULL OR object_lock_default_years > 0
    ),
    CHECK (object_lock_enabled = 0 OR versioning = 1)
) STRICT";

/// Durable bucket write reservation records.
const CREATE_BUCKET_WRITE_RESERVATIONS_TABLE: &str = "\
CREATE TABLE bucket_write_reservations (
    bucket_name      TEXT NOT NULL,
    reservation_id   TEXT NOT NULL CHECK (length(reservation_id) BETWEEN 1 AND 256),
    owner_token      TEXT NOT NULL CHECK (length(owner_token) BETWEEN 1 AND 256),
    cluster_epoch    INTEGER NOT NULL CHECK (cluster_epoch > 0),
    bucket_execution_generation INTEGER NOT NULL CHECK (bucket_execution_generation >= 0),
    bucket_incarnation_generation INTEGER NOT NULL CHECK (bucket_incarnation_generation >= 0),
    operation_kind   TEXT NOT NULL CHECK (length(operation_kind) BETWEEN 1 AND 64),
    created_at       INTEGER NOT NULL CHECK (created_at >= 0),
    lease_deadline   INTEGER NOT NULL CHECK (lease_deadline >= 0),
    target_context   TEXT,
    PRIMARY KEY (bucket_name, reservation_id),
    FOREIGN KEY (bucket_name) REFERENCES buckets(name) ON DELETE CASCADE
) STRICT";

/// Durable bucket delete write-drain records.
const CREATE_BUCKET_WRITE_DRAINS_TABLE: &str = "\
CREATE TABLE bucket_write_drains (
    bucket_name      TEXT PRIMARY KEY,
    drain_id         TEXT NOT NULL CHECK (length(drain_id) BETWEEN 1 AND 256),
    owner_token      TEXT NOT NULL CHECK (length(owner_token) BETWEEN 1 AND 256),
    cluster_epoch    INTEGER NOT NULL CHECK (cluster_epoch > 0),
    bucket_execution_generation INTEGER NOT NULL CHECK (bucket_execution_generation >= 0),
    state            INTEGER NOT NULL CHECK (state IN (0)),
    created_at       INTEGER NOT NULL CHECK (created_at >= 0),
    lease_deadline   INTEGER NOT NULL CHECK (lease_deadline >= 0),
    FOREIGN KEY (bucket_name) REFERENCES buckets(name) ON DELETE CASCADE
) STRICT";

/// Last durable DeleteBucket attempt outcome per bucket. The exact
/// FinalVisibilityProven drain identity also authorizes pending mark install.
const CREATE_BUCKET_DELETE_ATTEMPT_OUTCOMES_TABLE: &str = "\
CREATE TABLE bucket_delete_attempt_outcomes (
    bucket_name      TEXT PRIMARY KEY,
    drain_id         TEXT NOT NULL CHECK (length(drain_id) BETWEEN 1 AND 256),
    cluster_epoch    INTEGER NOT NULL CHECK (cluster_epoch > 0),
    bucket_execution_generation INTEGER NOT NULL CHECK (bucket_execution_generation >= 0),
    outcome          INTEGER NOT NULL CHECK (outcome IN (0, 1, 2, 3)),
    phase            INTEGER NOT NULL CHECK (phase IN (0, 1, 2, 3, 4, 5, 6, 7)),
    detail           TEXT NOT NULL CHECK (length(detail) <= 1024),
    post_reservation_next_object_pg_id INTEGER CHECK (
        post_reservation_next_object_pg_id IS NULL OR post_reservation_next_object_pg_id >= 0
    ),
    stream_cleanup_next_object_pg_id INTEGER CHECK (
        stream_cleanup_next_object_pg_id IS NULL OR stream_cleanup_next_object_pg_id >= 0
    ),
    stream_cleanup_next_session_id_marker TEXT,
    stream_cleanup_aborted_uploads INTEGER NOT NULL CHECK (
        stream_cleanup_aborted_uploads IN (0, 1)
    ),
    final_visibility_next_object_pg_id INTEGER CHECK (
        final_visibility_next_object_pg_id IS NULL OR final_visibility_next_object_pg_id >= 0
    ),
    finalizer_next_object_pg_id INTEGER CHECK (
        finalizer_next_object_pg_id IS NULL OR finalizer_next_object_pg_id >= 0
    ),
    updated_at       INTEGER NOT NULL CHECK (updated_at >= 0),
    FOREIGN KEY (bucket_name) REFERENCES buckets(name) ON DELETE CASCADE
) STRICT";

/// Index for bucket listing by owner and bucket name.
const CREATE_BUCKETS_OWNER_LIST_INDEX: &str = "\
CREATE INDEX idx_buckets_owner_list ON buckets (owner_principal, name)";

/// Per-PG monotonic counters for bucket execution freshness.
const CREATE_PG_COUNTERS_TABLE: &str = "\
CREATE TABLE pg_counters (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 0),
    next_bucket_execution_generation INTEGER NOT NULL DEFAULT 0 CHECK (next_bucket_execution_generation >= 0)
) STRICT";

/// Optional deployment identity binding for a configured PG store.
///
/// Environment-configured compatibility stores leave this table empty. Static
/// cluster initialization writes one row before publishing its root identity,
/// allowing later startup to distinguish the original PG database from an
/// empty or unrelated SQLite database copied under that root identity.
const CREATE_PG_DURABLE_IDENTITY_TABLE: &str = "\
CREATE TABLE pg_durable_identity (
    singleton      INTEGER PRIMARY KEY CHECK (singleton = 0),
    pg_id          INTEGER NOT NULL CHECK (pg_id >= 0),
    identity_bytes BLOB NOT NULL CHECK (length(identity_bytes) BETWEEN 1 AND 1024)
) STRICT";

/// Per-PG metadata command log entries accepted by this replica.
const CREATE_METADATA_COMMAND_LOG_TABLE: &str = "\
CREATE TABLE metadata_command_log (
    cluster_epoch    INTEGER NOT NULL CHECK (cluster_epoch > 0),
    pg_id            INTEGER NOT NULL CHECK (pg_id >= 0),
    log_index        INTEGER NOT NULL CHECK (log_index > 0),
    command_checksum INTEGER NOT NULL,
    command_bytes    BLOB NOT NULL,
    abandoned        INTEGER NOT NULL DEFAULT 0 CHECK (abandoned IN (0, 1)),
    previous_log_hash INTEGER,
    log_hash         INTEGER,
    pre_state_digest INTEGER,
    post_state_digest INTEGER,
    PRIMARY KEY (cluster_epoch, pg_id, log_index)
) STRICT";

/// Compact exact-identity proof for a terminal command whose full log row was
/// deleted through a verified checkpoint.
const CREATE_METADATA_COMMAND_TERMINAL_RECEIPTS_TABLE: &str = "\
CREATE TABLE metadata_command_terminal_receipts (
    cluster_epoch    INTEGER NOT NULL CHECK (cluster_epoch > 0),
    pg_id            INTEGER NOT NULL CHECK (pg_id >= 0),
    log_index        INTEGER NOT NULL CHECK (log_index > 0),
    command_checksum INTEGER NOT NULL,
    command_sha256   BLOB NOT NULL CHECK (length(command_sha256) = 32),
    abandoned        INTEGER NOT NULL CHECK (abandoned IN (0, 1)),
    previous_log_hash INTEGER NOT NULL,
    log_hash         INTEGER NOT NULL,
    PRIMARY KEY (cluster_epoch, pg_id, log_index)
) STRICT";

/// Per-PG unresolved metadata command slot.
///
/// Each PG database owns at most one slot. The command bytes are the canonical
/// applied command bytes, not serving metadata; this table is runtime
/// coordination state for retry and convergence.
const CREATE_METADATA_COMMAND_PENDING_SLOT_TABLE: &str = "\
CREATE TABLE metadata_command_pending_slot (
    singleton        INTEGER PRIMARY KEY CHECK (singleton = 0),
    cluster_epoch    INTEGER NOT NULL CHECK (cluster_epoch > 0),
    pg_id            INTEGER NOT NULL CHECK (pg_id >= 0),
    log_index        INTEGER NOT NULL CHECK (log_index > 0),
    command_checksum INTEGER NOT NULL,
    command_bytes    BLOB NOT NULL,
    publication_started INTEGER NOT NULL DEFAULT 0 CHECK (publication_started IN (0, 1)),
    placed_segment_reference_count INTEGER NOT NULL \
        CHECK (placed_segment_reference_count BETWEEN 0 AND 4294967295),
    reclaim_reference_count INTEGER NOT NULL DEFAULT 0 \
        CHECK (reclaim_reference_count BETWEEN 0 AND 4294967295),
    scope_bucket     TEXT
) STRICT";

/// Fixed-size pages of placed references extracted from the pending command.
///
/// Keeping each BLOB to at most one public discovery page makes SQLite reads
/// bounded without requiring incremental-BLOB handles in the request path.
const CREATE_METADATA_COMMAND_PENDING_PLACED_REFERENCE_PAGES_TABLE: &str = "\
CREATE TABLE metadata_command_pending_placed_reference_pages (
    singleton         INTEGER NOT NULL CHECK (singleton = 0),
    page_index        INTEGER NOT NULL CHECK (page_index >= 0),
    reference_count   INTEGER NOT NULL CHECK (reference_count BETWEEN 1 AND 64),
    encoded_references BLOB NOT NULL CHECK (length(encoded_references) = reference_count * 54),
    PRIMARY KEY (singleton, page_index),
    FOREIGN KEY (singleton) REFERENCES metadata_command_pending_slot(singleton) ON DELETE CASCADE
) STRICT";

/// Fixed-size pages of reclaim-only references extracted from the pending command.
const CREATE_METADATA_COMMAND_PENDING_RECLAIM_REFERENCE_PAGES_TABLE: &str = "\
CREATE TABLE metadata_command_pending_reclaim_reference_pages (
    singleton         INTEGER NOT NULL CHECK (singleton = 0),
    page_index        INTEGER NOT NULL CHECK (page_index >= 0),
    reference_count   INTEGER NOT NULL CHECK (reference_count BETWEEN 1 AND 64),
    encoded_references BLOB NOT NULL CHECK (length(encoded_references) = reference_count * 30),
    PRIMARY KEY (singleton, page_index),
    FOREIGN KEY (singleton) REFERENCES metadata_command_pending_slot(singleton) ON DELETE CASCADE
) STRICT";

/// Integrity-bound route dependencies extracted from the pending command.
///
/// Heartbeat collection reads this row instead of decoding the command envelope while
/// holding PG serialization. The singleton foreign key makes slot and sidecar lifetime
/// transactional; the checksum binds the complete command identity, checksum,
/// and every dependency field. Cleanup routes are sorted unique 12-byte
/// (epoch, PG) pairs, bounded by the route-history reference limit.
const CREATE_METADATA_COMMAND_PENDING_ROUTE_DEPENDENCIES_TABLE: &str = "\
CREATE TABLE metadata_command_pending_route_dependencies (
    singleton          INTEGER PRIMARY KEY CHECK (singleton = 0),
    command_checksum   INTEGER NOT NULL,
    dependency_count   INTEGER NOT NULL CHECK (dependency_count BETWEEN 0 AND 2),
    dependency_0_cluster_epoch INTEGER CHECK (
        dependency_0_cluster_epoch IS NULL OR dependency_0_cluster_epoch > 0
    ),
    dependency_0_bucket_route_hash INTEGER,
    dependency_1_cluster_epoch INTEGER CHECK (
        dependency_1_cluster_epoch IS NULL OR dependency_1_cluster_epoch > 0
    ),
    dependency_1_bucket_route_hash INTEGER,
    cleanup_routes BLOB NOT NULL CHECK (length(cleanup_routes) % 12 = 0 AND length(cleanup_routes) <= 49152),
    dependency_checksum INTEGER NOT NULL,
    CHECK (
        (dependency_count = 0 AND
         dependency_0_cluster_epoch IS NULL AND dependency_0_bucket_route_hash IS NULL AND
         dependency_1_cluster_epoch IS NULL AND dependency_1_bucket_route_hash IS NULL) OR
        (dependency_count = 1 AND
         dependency_0_cluster_epoch IS NOT NULL AND dependency_0_bucket_route_hash IS NOT NULL AND
         dependency_1_cluster_epoch IS NULL AND dependency_1_bucket_route_hash IS NULL) OR
        (dependency_count = 2 AND
         dependency_0_cluster_epoch IS NOT NULL AND dependency_0_bucket_route_hash IS NOT NULL AND
         dependency_1_cluster_epoch IS NOT NULL AND dependency_1_bucket_route_hash IS NOT NULL)
    ),
    FOREIGN KEY (singleton) REFERENCES metadata_command_pending_slot(singleton) ON DELETE CASCADE
) STRICT";

/// Per-PG durable metadata command replay state for this replica.
const CREATE_METADATA_COMMAND_REPLICA_STATE_TABLE: &str = "\
CREATE TABLE metadata_command_replica_state (
    singleton         INTEGER PRIMARY KEY CHECK (singleton = 0),
    cluster_epoch     INTEGER NOT NULL CHECK (cluster_epoch > 0),
    applied_log_index INTEGER NOT NULL DEFAULT 0 CHECK (applied_log_index >= 0),
    applied_log_hash_encoding_version INTEGER NOT NULL DEFAULT 1 \
        CHECK (applied_log_hash_encoding_version = 1),
    applied_log_hash  INTEGER NOT NULL DEFAULT 0,
    state_digest_encoding_version INTEGER NOT NULL DEFAULT 17 \
        CHECK (state_digest_encoding_version = 17),
    state_digest      INTEGER NOT NULL DEFAULT 0
) STRICT";

/// Durable verified metadata checkpoint candidates for future transfer and
/// compaction paths. The payload is a self-verifying canonical checkpoint
/// encoding; identity columns allow cheap selection without decoding every row.
const CREATE_METADATA_COMMAND_CHECKPOINTS_TABLE: &str = "\
CREATE TABLE metadata_command_checkpoints (
    cluster_epoch     INTEGER NOT NULL CHECK (cluster_epoch > 0),
    pg_id             INTEGER NOT NULL CHECK (pg_id >= 0),
    applied_log_index INTEGER NOT NULL CHECK (applied_log_index >= 0),
    applied_log_hash  INTEGER NOT NULL,
    state_digest      INTEGER NOT NULL,
    checkpoint_crc64  INTEGER NOT NULL,
    checkpoint_bytes  BLOB NOT NULL,
    PRIMARY KEY (cluster_epoch, pg_id, applied_log_index, applied_log_hash, state_digest)
) STRICT";

const CREATE_METADATA_COMMAND_CHECKPOINTS_SELECT_INDEX: &str = "\
CREATE INDEX idx_metadata_command_checkpoints_select \
ON metadata_command_checkpoints (cluster_epoch, pg_id, applied_log_index DESC)";

/// Per-table canonical digest cache used to update replica state cheaply after
/// command apply. Restart validation recomputes the materialized digest from
/// the command-owned tables and does not trust this cache.
const CREATE_METADATA_TABLE_DIGESTS_TABLE: &str = "\
CREATE TABLE metadata_table_digests (
    table_name   TEXT PRIMARY KEY,
    table_digest INTEGER NOT NULL,
    row_count    INTEGER NOT NULL DEFAULT 0 CHECK (row_count >= 0),
    row_hash_xor INTEGER NOT NULL DEFAULT 0,
    row_hash_sum INTEGER NOT NULL DEFAULT 0
) STRICT";

/// Durable cross-connection revision for the metadata digest cache. Digest
/// triggers bump this whenever command-owned metadata changes, allowing an open
/// PgStore handle to skip digest scans only when its clean revision still
/// matches the database.
const CREATE_METADATA_DIGEST_REVISION_TABLE: &str = "\
CREATE TABLE metadata_digest_revision (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 0),
    revision  INTEGER NOT NULL DEFAULT 0 CHECK (revision >= 0)
) STRICT";

/// Durable marker proving metadata digest triggers and cache stats were
/// bootstrapped atomically. Current schema creation writes the incomplete row;
/// bootstrap changes it to complete in the same transaction as installing the
/// triggers and cache rows.
const CREATE_METADATA_DIGEST_BOOTSTRAP_STATE_TABLE: &str = "\
CREATE TABLE metadata_digest_bootstrap_state (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 0),
    completed INTEGER NOT NULL CHECK (completed IN (0, 1))
) STRICT";

/// Bucket-scoped opaque subresource storage.
const CREATE_BUCKET_SUBRESOURCES_TABLE: &str = "\
CREATE TABLE bucket_subresources (
    bucket_name     TEXT NOT NULL,
    kind            INTEGER NOT NULL CHECK (kind IN (0, 1, 4, 5)),
    body            TEXT,
    generation      INTEGER NOT NULL DEFAULT 0 CHECK (generation >= 0),
    aux_int_1       INTEGER,
    PRIMARY KEY (bucket_name, kind),
    FOREIGN KEY (bucket_name) REFERENCES buckets(name) ON DELETE CASCADE,
    CHECK (aux_int_1 IS NULL OR aux_int_1 IN (0, 1))
) STRICT";

/// Index for scanning buckets by subresource kind without touching tombstones.
const CREATE_BUCKET_SUBRESOURCES_KIND_BUCKET_INDEX: &str = "\
CREATE INDEX idx_bucket_subresources_kind_bucket \
ON bucket_subresources (kind, bucket_name) WHERE body IS NOT NULL";

/// SQLite pragmas for per-PG databases: WAL mode, FULL synchronous.
const PG_PRAGMAS: &str = "\
PRAGMA journal_mode=WAL;
PRAGMA synchronous=FULL;
PRAGMA temp_store=MEMORY;
PRAGMA foreign_keys=ON;
";

/// Configure and initialize a per-PG database with the one supported schema.
///
/// Version zero is accepted only while the database has no user schema objects. Any
/// existing unversioned or differently versioned schema is unsupported and
/// fails closed; this project does not currently migrate PG databases.
pub fn init_pg_schema(conn: &Connection) -> Result<(), StoreError> {
    conn.execute_batch(PG_PRAGMAS)
        .map_err(|source| StoreError::Db {
            context: "configure PG database",
            source: source.into(),
        })?;

    let version = pg_schema_version(conn)?;
    if version == CURRENT_PG_SCHEMA_VERSION {
        return Ok(());
    }
    if version != 0 {
        return Err(StoreError::PgSchemaInvalid {
            reason: format!("unsupported version {version}; expected {CURRENT_PG_SCHEMA_VERSION}"),
        });
    }

    conn.execute_batch("BEGIN IMMEDIATE")
        .map_err(|source| StoreError::Db {
            context: "begin PG schema initialization",
            source: source.into(),
        })?;
    let result = (|| {
        let version = pg_schema_version(conn)?;
        if version == CURRENT_PG_SCHEMA_VERSION {
            return Ok(());
        }
        if version != 0 {
            return Err(StoreError::PgSchemaInvalid {
                reason: format!(
                    "unsupported version {version}; expected {CURRENT_PG_SCHEMA_VERSION}"
                ),
            });
        }

        let user_schema_object_count: u32 = conn
            .query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*'",
                [],
                |row| row.get(0),
            )
            .map_err(|source| StoreError::Db {
                context: "inspect unversioned PG database",
                source: source.into(),
            })?;
        if user_schema_object_count != 0 {
            return Err(StoreError::PgSchemaInvalid {
                reason: format!(
                    "unversioned database contains {user_schema_object_count} user schema objects; migrations are unsupported"
                ),
            });
        }

        create_current_pg_schema(conn).map_err(|source| StoreError::Db {
            context: "initialize current PG schema",
            source: source.into(),
        })
    })();
    match result {
        Ok(()) => conn.execute_batch("COMMIT").map_err(|source| {
            let _ = conn.execute_batch("ROLLBACK");
            StoreError::Db {
                context: "commit PG schema initialization",
                source: source.into(),
            }
        }),
        Err(error) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(error)
        }
    }
}

pub(crate) fn require_current_pg_schema(conn: &Connection) -> Result<(), StoreError> {
    let version = pg_schema_version(conn)?;
    if version != CURRENT_PG_SCHEMA_VERSION {
        return Err(StoreError::PgSchemaInvalid {
            reason: format!("unsupported version {version}; expected {CURRENT_PG_SCHEMA_VERSION}"),
        });
    }
    Ok(())
}

fn pg_schema_version(conn: &Connection) -> Result<u32, StoreError> {
    let raw: i64 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .map_err(|source| StoreError::Db {
            context: "read PG schema version",
            source: source.into(),
        })?;
    u32::try_from(raw).map_err(|_| StoreError::PgSchemaInvalid {
        reason: format!("schema version is outside the supported integer range: {raw}"),
    })
}

fn create_current_pg_schema(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute(CREATE_SHARDS_TABLE, [])?;
    conn.execute(CREATE_SHARD_WRITE_REVOCATIONS_TABLE, [])?;
    conn.execute(CREATE_SHARD_WRITE_REVOCATIONS_EXPIRY_INDEX, [])?;
    conn.execute(CREATE_SHARD_SCAVENGER_OBSERVATIONS_TABLE, [])?;
    conn.execute(CREATE_PLACED_SEGMENT_SHARD_REPAIRS_TABLE, [])?;
    conn.execute(CREATE_PLACED_SEGMENT_SHARD_BACKFILLS_TABLE, [])?;
    conn.execute(CREATE_OBJECTS_TABLE, [])?;
    conn.execute(CREATE_OBJECT_VERSION_COUNTERS_TABLE, [])?;
    conn.execute(CREATE_OBJECT_WRITE_COUNTERS_TABLE, [])?;
    conn.execute(CREATE_OBJECTS_LIST_INDEX, [])?;
    conn.execute(CREATE_OBJECTS_VERSIONS_INDEX, [])?;
    conn.execute(CREATE_OBJECTS_WRITE_SEQUENCE_INDEX, [])?;
    conn.execute(CREATE_OBJECTS_MULTIPART_COMPLETION_UPLOAD_INDEX, [])?;
    conn.execute(CREATE_MULTIPART_UPLOADS_TABLE, [])?;
    conn.execute(CREATE_MPU_BUCKET_KEY_INDEX, [])?;
    conn.execute(CREATE_MULTIPART_PARTS_TABLE, [])?;
    conn.execute(CREATE_OBJECT_PARTS_TABLE, [])?;
    conn.execute(CREATE_STREAM_UPLOADS_TABLE, [])?;
    conn.execute(CREATE_STREAM_UPLOAD_SEGMENTS_TABLE, [])?;
    conn.execute(CREATE_STREAM_OBJECT_CHUNKS_TABLE, [])?;
    conn.execute(CREATE_CHUNK_MANIFEST_RECLAIMS_TABLE, [])?;
    conn.execute(CREATE_CHUNK_MANIFEST_RECLAIM_CHUNKS_TABLE, [])?;
    conn.execute(CREATE_OBJECT_GENERATION_RESERVATIONS_TABLE, [])?;
    conn.execute(CREATE_DIRECT_PUT_STAGING_RESERVATIONS_INDEX, [])?;
    conn.execute(CREATE_MULTIPART_RECLAIMS_TABLE, [])?;
    conn.execute(CREATE_MULTIPART_RECLAIM_PARTS_TABLE, [])?;
    conn.execute(CREATE_MULTIPART_RECLAIM_PART_CHUNKS_TABLE, [])?;
    conn.execute(CREATE_OBJECT_PAYLOAD_RECLAIM_CLAIMS_TABLE, [])?;
    conn.execute(CREATE_MULTIPART_PART_CHUNKS_TABLE, [])?;
    conn.execute(CREATE_MULTIPART_PART_CHUNKS_VERSION_INDEX, [])?;
    conn.execute(CREATE_BUCKETS_TABLE, [])?;
    conn.execute(CREATE_BUCKET_WRITE_RESERVATIONS_TABLE, [])?;
    conn.execute(CREATE_BUCKET_WRITE_DRAINS_TABLE, [])?;
    conn.execute(CREATE_BUCKET_DELETE_ATTEMPT_OUTCOMES_TABLE, [])?;
    conn.execute(CREATE_BUCKET_DELETE_FINALIZE_CLAIMS_TABLE, [])?;
    conn.execute(CREATE_LIFECYCLE_SWEEP_CLAIMS_TABLE, [])?;
    conn.execute(CREATE_BUCKETS_OWNER_LIST_INDEX, [])?;
    conn.execute(CREATE_PG_COUNTERS_TABLE, [])?;
    conn.execute(CREATE_PG_DURABLE_IDENTITY_TABLE, [])?;
    conn.execute(CREATE_METADATA_COMMAND_LOG_TABLE, [])?;
    conn.execute(CREATE_METADATA_COMMAND_TERMINAL_RECEIPTS_TABLE, [])?;
    conn.execute(CREATE_METADATA_COMMAND_PENDING_SLOT_TABLE, [])?;
    conn.execute(
        CREATE_METADATA_COMMAND_PENDING_PLACED_REFERENCE_PAGES_TABLE,
        [],
    )?;
    conn.execute(
        CREATE_METADATA_COMMAND_PENDING_RECLAIM_REFERENCE_PAGES_TABLE,
        [],
    )?;
    conn.execute(CREATE_METADATA_COMMAND_PENDING_ROUTE_DEPENDENCIES_TABLE, [])?;
    conn.execute(CREATE_METADATA_COMMAND_REPLICA_STATE_TABLE, [])?;
    conn.execute(CREATE_METADATA_COMMAND_CHECKPOINTS_TABLE, [])?;
    conn.execute(CREATE_METADATA_COMMAND_CHECKPOINTS_SELECT_INDEX, [])?;
    conn.execute(CREATE_METADATA_TABLE_DIGESTS_TABLE, [])?;
    conn.execute(CREATE_METADATA_DIGEST_REVISION_TABLE, [])?;
    conn.execute(CREATE_METADATA_DIGEST_BOOTSTRAP_STATE_TABLE, [])?;
    conn.execute(
        "INSERT INTO pg_counters (singleton, next_bucket_execution_generation) \
         VALUES (0, 0)",
        [],
    )?;
    conn.execute(
        "INSERT INTO metadata_digest_revision (singleton, revision) \
         VALUES (0, 0)",
        [],
    )?;
    conn.execute(
        "INSERT INTO metadata_digest_bootstrap_state (singleton, completed) VALUES (0, 0)",
        [],
    )?;
    conn.execute(CREATE_BUCKET_SUBRESOURCES_TABLE, [])?;
    conn.execute(CREATE_BUCKET_SUBRESOURCES_KIND_BUCKET_INDEX, [])?;
    conn.execute(CREATE_OBJECT_PARTS_OFFSET_INDEX, [])?;
    create_multipart_checksum_triggers(conn)?;
    create_object_lock_triggers(conn)?;
    conn.pragma_update(None, "user_version", CURRENT_PG_SCHEMA_VERSION)?;
    Ok(())
}

fn create_multipart_checksum_triggers(conn: &Connection) -> Result<(), rusqlite::Error> {
    // Enforce valid checksum algorithm + type combinations across columns.
    //
    // Rules:
    //   - SHA1/SHA256/MD5/XXHash/SHA512 + FULL_OBJECT (1) → invalid
    //   - CRC64NVME (4) + COMPOSITE (0) → invalid
    //   - checksum_type without checksum_algorithm → invalid
    conn.execute_batch(
        "CREATE TRIGGER check_multipart_checksum_insert
         BEFORE INSERT ON multipart_uploads
         WHEN NEW.checksum_algorithm IS NOT NULL OR NEW.checksum_type IS NOT NULL
         BEGIN
           SELECT RAISE(ABORT, 'checksum_type without checksum_algorithm')
             WHERE NEW.checksum_type IS NOT NULL AND NEW.checksum_algorithm IS NULL;
           SELECT RAISE(ABORT, 'composite-only algorithm + FULL_OBJECT is invalid')
             WHERE NEW.checksum_algorithm IN (2, 3, 5, 6, 7, 8, 9) AND NEW.checksum_type = 1;
           SELECT RAISE(ABORT, 'CRC64NVME + COMPOSITE is invalid')
             WHERE NEW.checksum_algorithm = 4 AND NEW.checksum_type = 0;
         END;
         CREATE TRIGGER check_multipart_checksum_update
         BEFORE UPDATE ON multipart_uploads
         WHEN NEW.checksum_algorithm IS NOT NULL OR NEW.checksum_type IS NOT NULL
         BEGIN
           SELECT RAISE(ABORT, 'checksum_type without checksum_algorithm')
             WHERE NEW.checksum_type IS NOT NULL AND NEW.checksum_algorithm IS NULL;
           SELECT RAISE(ABORT, 'composite-only algorithm + FULL_OBJECT is invalid')
             WHERE NEW.checksum_algorithm IN (2, 3, 5, 6, 7, 8, 9) AND NEW.checksum_type = 1;
           SELECT RAISE(ABORT, 'CRC64NVME + COMPOSITE is invalid')
             WHERE NEW.checksum_algorithm = 4 AND NEW.checksum_type = 0;
         END;",
    )?;

    Ok(())
}

fn create_object_lock_triggers(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(
        "CREATE TRIGGER check_bucket_object_lock_insert
         BEFORE INSERT ON buckets
         BEGIN
           SELECT RAISE(ABORT, 'invalid bucket object lock default mode')
             WHERE NEW.object_lock_default_mode IS NOT NULL
               AND NEW.object_lock_default_mode NOT IN (0, 1);
           SELECT RAISE(ABORT, 'invalid bucket object lock default days')
             WHERE NEW.object_lock_default_days IS NOT NULL
               AND NEW.object_lock_default_days <= 0;
           SELECT RAISE(ABORT, 'invalid bucket object lock default years')
             WHERE NEW.object_lock_default_years IS NOT NULL
               AND NEW.object_lock_default_years <= 0;
           SELECT RAISE(ABORT, 'bucket object lock defaults require object lock enabled')
             WHERE NEW.object_lock_enabled = 0
               AND (
                 NEW.object_lock_default_mode IS NOT NULL
                 OR NEW.object_lock_default_days IS NOT NULL
                 OR NEW.object_lock_default_years IS NOT NULL
               );
           SELECT RAISE(ABORT, 'bucket object lock requires enabled versioning')
             WHERE NEW.object_lock_enabled = 1
               AND NEW.versioning != 1;
           SELECT RAISE(ABORT, 'bucket object lock default period requires mode')
             WHERE NEW.object_lock_default_mode IS NULL
               AND (
                 NEW.object_lock_default_days IS NOT NULL
                 OR NEW.object_lock_default_years IS NOT NULL
               );
           SELECT RAISE(ABORT, 'bucket object lock mode requires period')
             WHERE NEW.object_lock_default_mode IS NOT NULL
               AND NEW.object_lock_default_days IS NULL
               AND NEW.object_lock_default_years IS NULL;
           SELECT RAISE(ABORT, 'bucket object lock default days/years are mutually exclusive')
             WHERE NEW.object_lock_default_days IS NOT NULL
               AND NEW.object_lock_default_years IS NOT NULL;
         END;
         CREATE TRIGGER check_bucket_object_lock_update
         BEFORE UPDATE ON buckets
         BEGIN
           SELECT RAISE(ABORT, 'invalid bucket object lock default mode')
             WHERE NEW.object_lock_default_mode IS NOT NULL
               AND NEW.object_lock_default_mode NOT IN (0, 1);
           SELECT RAISE(ABORT, 'invalid bucket object lock default days')
             WHERE NEW.object_lock_default_days IS NOT NULL
               AND NEW.object_lock_default_days <= 0;
           SELECT RAISE(ABORT, 'invalid bucket object lock default years')
             WHERE NEW.object_lock_default_years IS NOT NULL
               AND NEW.object_lock_default_years <= 0;
           SELECT RAISE(ABORT, 'bucket object lock defaults require object lock enabled')
             WHERE NEW.object_lock_enabled = 0
               AND (
                 NEW.object_lock_default_mode IS NOT NULL
                 OR NEW.object_lock_default_days IS NOT NULL
                 OR NEW.object_lock_default_years IS NOT NULL
               );
           SELECT RAISE(ABORT, 'bucket object lock requires enabled versioning')
             WHERE NEW.object_lock_enabled = 1
               AND NEW.versioning != 1;
           SELECT RAISE(ABORT, 'bucket object lock cannot be disabled once enabled')
             WHERE OLD.object_lock_enabled = 1
               AND NEW.object_lock_enabled = 0;
           SELECT RAISE(ABORT, 'bucket object lock default period requires mode')
             WHERE NEW.object_lock_default_mode IS NULL
               AND (
                 NEW.object_lock_default_days IS NOT NULL
                 OR NEW.object_lock_default_years IS NOT NULL
               );
           SELECT RAISE(ABORT, 'bucket object lock mode requires period')
             WHERE NEW.object_lock_default_mode IS NOT NULL
               AND NEW.object_lock_default_days IS NULL
               AND NEW.object_lock_default_years IS NULL;
           SELECT RAISE(ABORT, 'bucket object lock default days/years are mutually exclusive')
             WHERE NEW.object_lock_default_days IS NOT NULL
               AND NEW.object_lock_default_years IS NOT NULL;
         END;
         CREATE TRIGGER check_object_lock_state_insert
         BEFORE INSERT ON objects
         BEGIN
           SELECT RAISE(ABORT, 'invalid object lock retention mode')
             WHERE NEW.object_lock_retention_mode IS NOT NULL
               AND NEW.object_lock_retention_mode NOT IN (0, 1);
           SELECT RAISE(ABORT, 'invalid object lock retain-until timestamp')
             WHERE NEW.object_lock_retain_until_ms IS NOT NULL
               AND NEW.object_lock_retain_until_ms <= 0;
           SELECT RAISE(ABORT, 'invalid object lock legal hold')
             WHERE NEW.object_lock_legal_hold NOT IN (0, 1, 2);
           SELECT RAISE(ABORT, 'object lock retention mode/date must be set together')
             WHERE (NEW.object_lock_retention_mode IS NULL) != (NEW.object_lock_retain_until_ms IS NULL);
           SELECT RAISE(ABORT, 'delete markers cannot carry object lock state')
             WHERE NEW.status = 1
               AND (
                 NEW.object_lock_retention_mode IS NOT NULL
                 OR NEW.object_lock_retain_until_ms IS NOT NULL
                 OR NEW.object_lock_legal_hold != 0
               );
         END;
         CREATE TRIGGER check_object_lock_state_update
         BEFORE UPDATE ON objects
         BEGIN
           SELECT RAISE(ABORT, 'invalid object lock retention mode')
             WHERE NEW.object_lock_retention_mode IS NOT NULL
               AND NEW.object_lock_retention_mode NOT IN (0, 1);
           SELECT RAISE(ABORT, 'invalid object lock retain-until timestamp')
             WHERE NEW.object_lock_retain_until_ms IS NOT NULL
               AND NEW.object_lock_retain_until_ms <= 0;
           SELECT RAISE(ABORT, 'invalid object lock legal hold')
             WHERE NEW.object_lock_legal_hold NOT IN (0, 1, 2);
           SELECT RAISE(ABORT, 'object lock retention mode/date must be set together')
             WHERE (NEW.object_lock_retention_mode IS NULL) != (NEW.object_lock_retain_until_ms IS NULL);
           SELECT RAISE(ABORT, 'delete markers cannot carry object lock state')
             WHERE NEW.status = 1
               AND (
                 NEW.object_lock_retention_mode IS NOT NULL
                 OR NEW.object_lock_retain_until_ms IS NOT NULL
                 OR NEW.object_lock_legal_hold != 0
               );
         END;
         CREATE TRIGGER check_multipart_object_lock_insert
         BEFORE INSERT ON multipart_uploads
         BEGIN
           SELECT RAISE(ABORT, 'invalid multipart object lock retention mode')
             WHERE NEW.object_lock_retention_mode IS NOT NULL
               AND NEW.object_lock_retention_mode NOT IN (0, 1);
           SELECT RAISE(ABORT, 'invalid multipart object lock retain-until timestamp')
             WHERE NEW.object_lock_retain_until_ms IS NOT NULL
               AND NEW.object_lock_retain_until_ms <= 0;
           SELECT RAISE(ABORT, 'invalid multipart object lock legal hold')
             WHERE NEW.object_lock_legal_hold NOT IN (0, 1, 2);
           SELECT RAISE(ABORT, 'multipart object lock retention mode/date must be set together')
             WHERE (NEW.object_lock_retention_mode IS NULL) != (NEW.object_lock_retain_until_ms IS NULL);
         END;
         CREATE TRIGGER check_multipart_object_lock_update
         BEFORE UPDATE ON multipart_uploads
         BEGIN
           SELECT RAISE(ABORT, 'invalid multipart object lock retention mode')
             WHERE NEW.object_lock_retention_mode IS NOT NULL
               AND NEW.object_lock_retention_mode NOT IN (0, 1);
           SELECT RAISE(ABORT, 'invalid multipart object lock retain-until timestamp')
             WHERE NEW.object_lock_retain_until_ms IS NOT NULL
               AND NEW.object_lock_retain_until_ms <= 0;
           SELECT RAISE(ABORT, 'invalid multipart object lock legal hold')
             WHERE NEW.object_lock_legal_hold NOT IN (0, 1, 2);
           SELECT RAISE(ABORT, 'multipart object lock retention mode/date must be set together')
             WHERE (NEW.object_lock_retention_mode IS NULL) != (NEW.object_lock_retain_until_ms IS NULL);
         END;",
    )?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FrozenPgSchemaManifest {
        version: u32,
        catalogue: &'static str,
    }

    const FROZEN_PG_SCHEMA_MANIFESTS: &[FrozenPgSchemaManifest] = &[
        FrozenPgSchemaManifest {
            version: 1,
            catalogue: include_str!("schema_manifests/pg_schema_v1.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 2,
            catalogue: include_str!("schema_manifests/pg_schema_v2.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 3,
            catalogue: include_str!("schema_manifests/pg_schema_v3.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 4,
            catalogue: include_str!("schema_manifests/pg_schema_v4.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 5,
            catalogue: include_str!("schema_manifests/pg_schema_v5.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 6,
            catalogue: include_str!("schema_manifests/pg_schema_v6.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 7,
            catalogue: include_str!("schema_manifests/pg_schema_v7.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 8,
            catalogue: include_str!("schema_manifests/pg_schema_v8.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 9,
            catalogue: include_str!("schema_manifests/pg_schema_v9.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 10,
            catalogue: include_str!("schema_manifests/pg_schema_v10.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 11,
            catalogue: include_str!("schema_manifests/pg_schema_v11.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 12,
            catalogue: include_str!("schema_manifests/pg_schema_v12.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 13,
            catalogue: include_str!("schema_manifests/pg_schema_v13.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 14,
            catalogue: include_str!("schema_manifests/pg_schema_v14.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 15,
            catalogue: include_str!("schema_manifests/pg_schema_v15.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 16,
            catalogue: include_str!("schema_manifests/pg_schema_v16.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 17,
            catalogue: include_str!("schema_manifests/pg_schema_v17.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 18,
            catalogue: include_str!("schema_manifests/pg_schema_v18.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 19,
            catalogue: include_str!("schema_manifests/pg_schema_v19.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 20,
            catalogue: include_str!("schema_manifests/pg_schema_v20.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 21,
            catalogue: include_str!("schema_manifests/pg_schema_v21.catalogue"),
        },
        FrozenPgSchemaManifest {
            version: 22,
            catalogue: include_str!("schema_manifests/pg_schema_v22.catalogue"),
        },
    ];

    fn canonical_pg_schema_catalogue(conn: &Connection) -> String {
        use std::fmt::Write as _;

        // sqlite_schema retains the complete normalized CREATE statement for tables,
        // indexes, views, and triggers. Selecting by the owning table rather than by
        // object name deliberately retains SQLite-created primary/unique auto-indexes.
        let mut stmt = conn
            .prepare(
                "SELECT type, name, tbl_name, sql \
                 FROM sqlite_schema \
                 WHERE tbl_name NOT GLOB 'sqlite_*' \
                 ORDER BY type, name",
            )
            .unwrap();
        let objects = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();

        let mut manifest = format!("object-count={}\n", objects.len());
        for (object_type, name, table_name, sql) in objects {
            manifest.push_str("object\n");
            for (field_name, value) in [
                ("type", Some(object_type.as_str())),
                ("name", Some(name.as_str())),
                ("table", Some(table_name.as_str())),
                ("sql", sql.as_deref()),
            ] {
                write!(manifest, "{field_name}=").unwrap();
                match value {
                    Some(value) => {
                        write!(manifest, "{}:", value.len()).unwrap();
                        manifest.push_str(value);
                    }
                    None => manifest.push('-'),
                }
                manifest.push('\n');
            }
        }
        manifest
    }

    fn validate_frozen_pg_schema_catalogue(catalogue: &str) {
        fn take_prefix(input: &mut &[u8], prefix: &[u8]) {
            assert!(
                input.starts_with(prefix),
                "invalid frozen PG schema catalogue framing"
            );
            *input = &input[prefix.len()..];
        }

        fn take_decimal(input: &mut &[u8], delimiter: u8) -> usize {
            let end = input
                .iter()
                .position(|byte| *byte == delimiter)
                .expect("frozen PG schema catalogue field is missing its delimiter");
            let value = std::str::from_utf8(&input[..end])
                .expect("frozen PG schema catalogue length is not UTF-8")
                .parse()
                .expect("frozen PG schema catalogue length is not decimal");
            *input = &input[end + 1..];
            value
        }

        let mut input = catalogue.as_bytes();
        take_prefix(&mut input, b"object-count=");
        let object_count = take_decimal(&mut input, b'\n');
        for _ in 0..object_count {
            take_prefix(&mut input, b"object\n");
            for field in [b"type=".as_slice(), b"name=", b"table=", b"sql="] {
                take_prefix(&mut input, field);
                if input.starts_with(b"-") {
                    take_prefix(&mut input, b"-\n");
                    continue;
                }
                let length = take_decimal(&mut input, b':');
                assert!(
                    input.len() >= length,
                    "frozen PG schema catalogue field is truncated"
                );
                input = &input[length..];
                take_prefix(&mut input, b"\n");
            }
        }
        assert!(
            input.is_empty(),
            "frozen PG schema catalogue has trailing data"
        );
    }

    fn in_memory_schema() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        init_pg_schema(&conn).unwrap();
        conn
    }

    #[test]
    fn direct_put_sweep_page_uses_partial_reservation_index() {
        let conn = in_memory_schema();
        let sql = format!(
            "EXPLAIN QUERY PLAN {}",
            super::super::metadata::DIRECT_PUT_STAGING_PAGE_SQL
        );
        let mut statement = conn.prepare(&sql).unwrap();
        let plan = statement
            .query_map(rusqlite::params!["", 128], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert!(
            plan.iter()
                .any(|detail| detail.contains("USING INDEX idx_direct_put_staging_reservations")),
            "{plan:?}"
        );
    }

    #[test]
    fn init_pg_schema_records_and_accepts_only_the_current_version() {
        let conn = Connection::open_in_memory().unwrap();
        init_pg_schema(&conn).unwrap();
        assert_eq!(pg_schema_version(&conn).unwrap(), CURRENT_PG_SCHEMA_VERSION);

        init_pg_schema(&conn).unwrap();
    }

    #[test]
    fn current_pg_schema_matches_frozen_versioned_manifest_and_requires_version_bump() {
        let conn = in_memory_schema();
        assert_eq!(pg_schema_version(&conn).unwrap(), CURRENT_PG_SCHEMA_VERSION);

        let frozen_versions = FROZEN_PG_SCHEMA_MANIFESTS
            .iter()
            .map(|manifest| manifest.version)
            .collect::<Vec<_>>();
        assert_eq!(
            frozen_versions,
            [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22]
        );
        for manifest in FROZEN_PG_SCHEMA_MANIFESTS {
            validate_frozen_pg_schema_catalogue(manifest.catalogue);
        }
        assert_ne!(
            FROZEN_PG_SCHEMA_MANIFESTS[0].catalogue, FROZEN_PG_SCHEMA_MANIFESTS[1].catalogue,
            "schema v2 changed ACL defaults and added proof-carrier version columns"
        );
        assert_eq!(
            FROZEN_PG_SCHEMA_MANIFESTS[0]
                .catalogue
                .matches("DEFAULT ''")
                .count(),
            3
        );
        assert!(!FROZEN_PG_SCHEMA_MANIFESTS[0]
            .catalogue
            .contains("applied_log_hash_encoding_version"));
        assert!(!FROZEN_PG_SCHEMA_MANIFESTS[0]
            .catalogue
            .contains("state_digest_encoding_version"));
        assert_eq!(
            FROZEN_PG_SCHEMA_MANIFESTS[1]
                .catalogue
                .matches("ARGMIN-ACL-GRANTS/1")
                .count(),
            3
        );
        assert!(FROZEN_PG_SCHEMA_MANIFESTS[1]
            .catalogue
            .contains("applied_log_hash_encoding_version"));
        assert!(FROZEN_PG_SCHEMA_MANIFESTS[1]
            .catalogue
            .contains("state_digest_encoding_version"));

        let current_manifest = FROZEN_PG_SCHEMA_MANIFESTS
            .iter()
            .find(|manifest| manifest.version == CURRENT_PG_SCHEMA_VERSION)
            .expect("the current PG schema version must have an immutable manifest");
        assert_eq!(
            canonical_pg_schema_catalogue(&conn),
            current_manifest.catalogue,
            "the physical PG schema changed without advancing CURRENT_PG_SCHEMA_VERSION and appending an immutable manifest"
        );
    }

    #[test]
    fn canonical_pg_schema_catalogue_excludes_only_sqlite_reserved_prefix() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE sqliteX_manifest_escape (value INTEGER); \
             CREATE VIEW sqliteX_manifest_view AS \
             SELECT value FROM sqliteX_manifest_escape;",
        )
        .unwrap();

        let catalogue = canonical_pg_schema_catalogue(&conn);
        assert!(catalogue.contains("name=23:sqliteX_manifest_escape"));
        assert!(catalogue.contains("name=21:sqliteX_manifest_view"));
        assert!(catalogue.contains("table=23:sqliteX_manifest_escape"));
        assert!(catalogue.contains("table=21:sqliteX_manifest_view"));
        assert!(catalogue.starts_with("object-count=2\n"));
    }

    #[test]
    fn init_pg_schema_rejects_an_existing_unversioned_schema() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute("CREATE TABLE obsolete_layout (value INTEGER)", [])
            .unwrap();

        let error = init_pg_schema(&conn).unwrap_err();
        assert!(matches!(error, StoreError::PgSchemaInvalid { .. }));
        assert!(error
            .to_string()
            .contains("unversioned database contains 1 user schema objects"));
        assert_eq!(pg_schema_version(&conn).unwrap(), 0);
    }

    #[test]
    fn init_pg_schema_rejects_an_existing_unversioned_view() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute("CREATE VIEW legacy_view AS SELECT 1", [])
            .unwrap();

        let error = init_pg_schema(&conn).unwrap_err();
        assert!(matches!(error, StoreError::PgSchemaInvalid { .. }));
        assert!(error
            .to_string()
            .contains("unversioned database contains 1 user schema objects"));
        assert_eq!(pg_schema_version(&conn).unwrap(), 0);
        let view_count: u32 = conn
            .query_row(
                "SELECT count(*) FROM sqlite_schema WHERE type = 'view' AND name = 'legacy_view'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(view_count, 1, "rejection must leave the view unchanged");
    }

    #[test]
    fn init_pg_schema_rejects_and_preserves_unversioned_sqlitex_objects() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE sqliteX_existing_table (value INTEGER); \
             CREATE VIEW sqliteX_existing_view AS \
             SELECT value FROM sqliteX_existing_table;",
        )
        .unwrap();

        let error = init_pg_schema(&conn).unwrap_err();
        assert!(matches!(error, StoreError::PgSchemaInvalid { .. }));
        assert!(error
            .to_string()
            .contains("unversioned database contains 2 user schema objects"));
        assert_eq!(pg_schema_version(&conn).unwrap(), 0);
        let object_count: u32 = conn
            .query_row(
                "SELECT count(*) FROM sqlite_schema \
                 WHERE name IN ('sqliteX_existing_table', 'sqliteX_existing_view')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(object_count, 2, "rejection must preserve both objects");
    }

    #[test]
    fn init_pg_schema_rejects_an_unsupported_version() {
        for version in [
            1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 23,
        ] {
            let conn = Connection::open_in_memory().unwrap();
            conn.pragma_update(None, "user_version", version).unwrap();

            let error = init_pg_schema(&conn).unwrap_err();
            assert!(matches!(error, StoreError::PgSchemaInvalid { .. }));
            assert!(error.to_string().contains(&format!(
                "unsupported version {version}; expected {CURRENT_PG_SCHEMA_VERSION}"
            )));
        }
    }

    #[test]
    fn init_pg_schema_creates_only_strict_user_tables() {
        let conn = in_memory_schema();
        let table_count: u32 = conn
            .query_row(
                "SELECT count(*) FROM pragma_table_list \
                 WHERE schema = 'main' AND type = 'table' AND name NOT GLOB 'sqlite_*'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(table_count > 0, "schema should create user tables");

        let mut stmt = conn
            .prepare(
                "SELECT name FROM pragma_table_list \
                 WHERE schema = 'main' \
                   AND type = 'table' \
                   AND name NOT GLOB 'sqlite_*' \
                   AND strict = 0 \
                 ORDER BY name",
            )
            .unwrap();
        let non_strict_tables = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();

        assert!(
            non_strict_tables.is_empty(),
            "all schema tables should be STRICT; non-strict tables: {non_strict_tables:?}"
        );
    }

    #[test]
    fn bucket_subresource_schema_rejects_unassigned_kind_values() {
        let conn = in_memory_schema();
        conn.execute_batch("PRAGMA foreign_keys=OFF").unwrap();

        for kind in [2, 3] {
            let error = conn
                .execute(
                    "INSERT INTO bucket_subresources \
                     (bucket_name, kind, body, generation, aux_int_1) \
                     VALUES ('bucket', ?1, NULL, 0, NULL)",
                    [kind],
                )
                .unwrap_err();
            assert!(
                error.to_string().contains("CHECK constraint failed"),
                "unexpected error for kind {kind}: {error}"
            );
        }
    }

    #[test]
    fn multipart_terminal_history_has_no_standalone_table() {
        let conn = in_memory_schema();
        let table_count: u32 = conn
            .query_row(
                "SELECT count(*) FROM pragma_table_list \
                 WHERE schema = 'main' AND type = 'table' \
                   AND name = 'completed_multipart_uploads'",
                [],
                |row| row.get(0),
            )
            .unwrap();

        assert_eq!(table_count, 0);
    }

    #[test]
    fn strict_schema_rejects_wrong_storage_class() {
        let conn = in_memory_schema();
        let err = conn
            .execute(
                "INSERT INTO pg_counters (singleton, next_bucket_execution_generation) \
                 VALUES (1, 'not-an-integer')",
                [],
            )
            .expect_err("STRICT table should reject text in INTEGER column");

        assert!(
            matches!(
                err,
                rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error {
                        code: rusqlite::ffi::ErrorCode::ConstraintViolation,
                        ..
                    },
                    _
                )
            ),
            "expected SQLite constraint failure, got: {err:?}"
        );
    }
}
