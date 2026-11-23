// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read only the append's two windows, selected reference and fixed resource
//! roles. Later append/terminal progress cannot require an unbounded prefix scan.
use super::*;

fn window(
    conn: &Connection,
    subject: &StagingSubject,
    index: u32,
) -> Result<StagingWindow, PersistenceError> {
    let mut statement = conn.prepare_cached(
        "SELECT * FROM payload_staging_windows WHERE attempt = ?1 AND window_index = ?2",
    )?;
    let mut rows = statement.query(params![subject.id.attempt, index])?;
    let mut window = read_window(
        rows.next()?
            .ok_or(PersistenceError::Row("append retirement window missing"))?,
        subject,
    )?;
    let mut statement = conn.prepare_cached("SELECT shard_index, node_id FROM payload_staging_participants WHERE attempt = ?1 AND window_index = ?2 ORDER BY shard_index LIMIT 33")?;
    let mut rows = statement.query(params![subject.id.attempt, index])?;
    while let Some(row) = rows.next()? {
        if row.get::<_, u32>(0)? as usize != window.participants.files.len()
            || window.participants.files.len() == 32
        {
            return Err(StagingInvariant::Placement.into());
        }
        window.participants.files.push(NodeId::new(row.get(1)?));
    }
    window.validate(subject)?;
    Ok(window)
}

pub(in super::super) fn require_append_retirement(
    conn: &Connection,
    subject: &StagingSubject,
    next: &StagingWindow,
    segment: &crate::StreamUploadSegmentRecord,
    topology: &PgTopology,
) -> Result<(), PersistenceError> {
    if conn.is_autocommit() {
        return Err(PersistenceError::TransactionRequired);
    }
    let mut statement =
        conn.prepare_cached("SELECT * FROM payload_staging_owners WHERE attempt = ?1")?;
    let mut rows = statement.query([&subject.id.attempt])?;
    let mut owner = read_owner(
        rows.next()?
            .ok_or(PersistenceError::Row("append retirement owner missing"))?,
    )?;
    if owner.subject != *subject
        || owner.reserved_end.get() < next.end.get()
        || owner.maximum_cutoff_ms < next.cutoff_ms
        || topology.object_pg_for(&subject.bucket, &subject.key) != subject.object_pg.get()
        || matches!(subject.target, StagingTarget::DirectPut)
    {
        return Err(PersistenceError::Row("append retirement owner differs"));
    }
    if window(conn, subject, next.index)? != *next {
        return Err(PersistenceError::Row(
            "append retirement next window differs",
        ));
    }
    let selected = window(conn, subject, segment.segment_index)?;
    if selected.index.checked_add(1) != Some(next.index)
        || selected.end != next.start
        || selected.segment_hash != segment.segment_okh
        || selected.start != segment.segment_vid
        || selected.participants.data_pg.get() != segment.data_pg_id
        || selected.participants.placement_epoch != segment.placement_cluster_epoch
        || selected.geometry.ec
            != (crate::EcShape {
                k: segment.ec_k,
                m: segment.ec_m,
            })
        || segment.size > selected.geometry.logical_bound
        || subject.data_pg(topology, selected.index) != selected.participants.data_pg.get()
        || subject.data_pg(topology, next.index) != next.participants.data_pg.get()
    {
        return Err(PersistenceError::Row(
            "append retirement selected window differs",
        ));
    }
    let mut statement = conn.prepare_cached("SELECT * FROM payload_staging_resources WHERE attempt = ?1 AND role IN (0, 1) ORDER BY role LIMIT 2")?;
    let mut rows = statement.query([&subject.id.attempt])?;
    while let Some(row) = rows.next()? {
        append_resource(&mut owner, row)?;
    }
    owner.validate_resources()?;
    for resource in [&owner.resources.creation, &owner.resources.finalization] {
        if let ResourceResponsibility::Live(proof) | ResourceResponsibility::ReleaseDue(proof) =
            resource
        {
            if proof.release_pg.get() != topology.bucket_pg_for(&subject.bucket) {
                return Err(StagingInvariant::Resource.into());
            }
        }
    }
    let mut statement = conn.prepare_cached(
        "SELECT * FROM payload_staging_references WHERE attempt = ?1 AND window_index = ?2",
    )?;
    let mut rows = statement.query(params![subject.id.attempt, selected.index])?;
    let reference = rows.next()?.map(read_reference).transpose()?;
    let unreferenced = matches!(
        owner.lifecycle,
        StagingLifecycle::Retiring(
            StagingRetirement::Unpublished | StagingRetirement::PublishedUnreferenced
        )
    );
    if reference.is_none() != unreferenced {
        return Err(StagingInvariant::Reference.into());
    }
    if let Some(reference) = reference {
        if reference.window_index != selected.index
            || reference.segment_hash != segment.segment_okh
            || reference.physical_vid != segment.segment_vid
            || reference.logical_size != segment.size
            || Some(reference.stored_size) != selected.geometry.codec.stored_size(segment.size)
        {
            return Err(StagingInvariant::Reference.into());
        }
        owner.validate_reference_destination(&reference)?;
    }
    let high_water = conn.query_row("SELECT max_committed_generation FROM object_write_counters WHERE bucket = ?1 AND key = ?2",
        params![subject.bucket, subject.key], |row| row.get::<_, Option<u64>>(0)).optional()?.flatten();
    subject.require_generation_high_water(high_water)?;
    Ok(())
}
