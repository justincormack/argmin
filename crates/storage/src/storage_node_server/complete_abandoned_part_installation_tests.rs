// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real admitted receiver/SQLite boundary; no socket or all-member handoff claim.
use super::*;
use AbandonedPartInstallationObservation as O;

impl StorageNodeServer {
    pub(in crate::node_runtime) fn test_remote_part_installation(
        &self,
        source: (MetadataCommandId, u64, &[u8]),
        case: &str,
        mut hook: impl FnMut(&PgStore, &'static str) -> Result<(), StoreError>,
    ) {
        let handler = self.connection_handler();
        let route = complete_settled_prefix::Request {
            node: handler.config.node_id,
            epoch: source.0.cluster_epoch(),
            pg: source.0.pg_id(),
            topology: complete_settled_prefix::topology_digest(handler.node.pg_topology()),
            deadline: StorageRpcOperationDeadline {
                portable_wall_valid_until_ms: crate::clock::current_time_millis() + 60_000,
            },
        };
        let request = wire::encode_request(wire::Request {
            route,
            source_index: source.0.log_index(),
            source_checksum: source.1,
            source: source.2,
        })
        .unwrap();
        let query = Query::decode(request.bytes(), handler.node.pg_topology()).unwrap();
        let mut session =
            StorageNodeSession::new(Arc::clone(&handler.read_handles), Arc::clone(&handler.node));
        session
            .acquire_metadata_command_pg_lock(
                &handler.metadata_command_locks,
                route.node,
                StorageNodeMetadataCommandLockBinding {
                    pg_id: route.pg,
                    cluster_epoch: route.epoch,
                    authority: StorageNodeMetadataCommandLockAuthority::CurrentPrimary,
                },
                None,
            )
            .unwrap();
        let admission = handler
            .route_admission
            .acquire(StorageNodeRouteAdmissionClass::Active);
        let prepared = handler
            .prepare_abandoned_part(&session, &admission, &query, |_| {})
            .unwrap();
        let response = prepared.response().unwrap().to_vec();
        prepared.park().unwrap();
        drop(query);
        let mut loan = handler
            .borrow_abandoned_part_preparation(
                &session,
                &admission,
                route.pg,
                request.bytes(),
                &response,
            )
            .unwrap();
        assert_eq!(
            loan._slot.as_ref().unwrap().installation,
            O::NoAttemptObserved
        );
        {
            let pg = handler.node.get_pg(route.pg.get()).unwrap();
            hook(&pg, "prepared").unwrap();
        }
        let cutoff = loan
            ._slot
            .as_ref()
            .unwrap()
            .cutoff
            .portable_wall_valid_until_ms;
        let local_deadline = loan._slot.as_ref().unwrap().deadline;
        let query_deadline = loan._slot.as_ref().unwrap().query_deadline;
        let query_fence = loan._slot.as_ref().unwrap().query_fence;
        let fence = loan._slot.as_ref().unwrap().fence;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            loan.install(|pg, phase| {
                if (case == "expiry-effect" && phase == "before-effect")
                    || (case == "expiry-commit" && phase == "before-commit")
                {
                    assert!(cutoff < route.deadline.portable_wall_valid_until_ms);
                    std::thread::sleep(
                        local_deadline.saturating_duration_since(Instant::now())
                            + Duration::from_millis(1),
                    );
                    // Only the retained local attempt expires, not the original
                    // query/server fences or either absolute wire cutoff.
                    query_fence.require_valid_for(route.epoch).unwrap();
                    fence.require_valid_for(route.epoch).unwrap();
                    assert!(Instant::now() < query_deadline);
                    assert!(crate::clock::current_time_millis() < cutoff);
                    handler
                        .validate_pg_route(route.node, route.epoch, route.pg)
                        .unwrap();
                }
                hook(pg, phase)
            })
        }));
        if case == "panic" {
            assert!(result.is_err());
        } else if matches!(case, "healthy" | "confirmed") {
            result.unwrap().unwrap();
        } else {
            let error = result
                .unwrap()
                .expect_err("injected failure was not observed");
            if case.starts_with("expiry-") {
                assert!(
                    error.to_string().contains("installation retained cutoff"),
                    "{error}"
                );
            }
        }
        let confirmed = matches!(case, "healthy" | "confirmed");
        assert_eq!(
            loan._slot.as_ref().unwrap().installation,
            if confirmed {
                O::Installed
            } else {
                O::Unconfirmed
            }
        );
        {
            let pg = handler.node.get_pg(route.pg.get()).unwrap();
            hook(&pg, "after-attempt").unwrap();
        }
        // Drop/reborrow the continuation, not the parked owner. This neither
        // resets history nor recreates its immutable clocks or command pair.
        drop(loan);
        if case.starts_with("expiry-") {
            assert!(handler
                .borrow_abandoned_part_preparation(
                    &session,
                    &admission,
                    route.pg,
                    request.bytes(),
                    &response
                )
                .is_err());
        } else {
            let mut loan = handler
                .borrow_abandoned_part_preparation(
                    &session,
                    &admission,
                    route.pg,
                    request.bytes(),
                    &response,
                )
                .unwrap();
            let result = loan.install(|_, stage| {
                assert!(!confirmed, "confirmed installation redispatched at {stage}");
                Ok(())
            });
            if matches!(case, "damaged-replay" | "changed") {
                assert!(result.is_err());
                assert_eq!(loan._slot.as_ref().unwrap().installation, O::Unconfirmed);
            } else {
                result.unwrap();
                assert_eq!(loan._slot.as_ref().unwrap().installation, O::Installed);
            }
        }
        let held = &session.metadata_command_guards[&route.pg];
        let slot = held.abandoned_part_preparation.borrow();
        let owner = slot.as_ref().unwrap();
        assert_eq!(owner.request, request.bytes());
        assert_eq!(owner.response, response);
        drop(slot);
        let pg = handler.node.get_pg(route.pg.get()).unwrap();
        hook(&pg, "finished").unwrap();
    }
}
