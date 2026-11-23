// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Receiver-only continuation; no socket or replacement-acceptance claims.
use super::*;

trait NotClone<A> {
    fn check() {}
}
impl<T: ?Sized> NotClone<()> for T {}
impl<T: Clone> NotClone<u8> for T {}

impl StorageNodeConnectionHandler {
    pub(in super::super) fn test_abandoned_part_parking(
        &self,
        mut session: StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        query: Query,
        case: &str,
    ) {
        let _ = <ParkedPartPreparation as NotClone<_>>::check;
        let _ = <PartPreparationContinuation<'_> as NotClone<_>>::check;
        let request = query.request.bytes().to_vec();
        let route = query.route;
        let prepared = self
            .prepare_abandoned_part(&session, admission, &query, |_| {})
            .unwrap();
        let stale = self
            .prepare_abandoned_part(&session, admission, &query, |_| {})
            .unwrap();
        let response = prepared.response().unwrap().to_vec();
        let bounds = (
            query.deadline,
            prepared.binding.deadline,
            prepared.binding.cutoff,
        );
        prepared.park().unwrap();
        assert!(stale.response().is_err());
        assert!(
            stale.park().is_err(),
            "outstanding capture overwrote the parked owner"
        );
        drop(query); // The request frame/query is gone; retained clocks must not be rebound.

        let inspect = || {
            self.borrow_abandoned_part_preparation(
                &session, admission, route.pg, &request, &response,
            )
        };
        let loan = inspect().unwrap();
        let parked = loan._slot.as_ref().unwrap();
        assert_eq!(
            (parked.query_deadline, parked.deadline, parked.cutoff),
            bounds
        );
        assert!(inspect().is_err(), "concurrent loan was accepted");
        drop(loan);
        assert!(self
            .borrow_abandoned_part_preparation(
                &session,
                admission,
                PgId::new(route.pg.get() + 1),
                &request,
                &response
            )
            .is_err());
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _loan = inspect().unwrap();
            panic!("injected preparation continuation unwind");
        }));
        assert!(unwind.is_err());
        drop(inspect().unwrap());

        let renewed = Query::decode(&request, self.node.pg_topology()).unwrap();
        assert!(self
            .prepare_abandoned_part(&session, admission, &renewed, |_| panic!(
                "parked preparation recaptured storage"
            ))
            .is_err());
        for permit in [
            self.route_admission
                .acquire(StorageNodeRouteAdmissionClass::RetainedCleanup),
            StorageNodeRouteAdmissionGate::default()
                .acquire(StorageNodeRouteAdmissionClass::Active),
        ] {
            assert!(self
                .borrow_abandoned_part_preparation(&session, &permit, route.pg, &request, &response)
                .is_err());
        }
        // Fully valid framing is not the receiver's retained preparation.
        for field in 0..3 {
            let decoded = renewed.request.decode_response(&response).unwrap();
            let mut prefix = decoded.prefix;
            let mut cutoff = decoded.cutoff;
            let mut body = decoded.command.command.to_vec();
            match field {
                0 => prefix.applied_log_index += 1,
                1 => cutoff.portable_wall_valid_until_ms -= 1,
                2 => *body.last_mut().unwrap() ^= 1,
                _ => unreachable!(),
            }
            let crossed = wire::encode_response(
                &renewed.request,
                prefix,
                crate::storage_rpc::complete_applied::BorrowedRequest {
                    node_id: route.node,
                    epoch: route.epoch,
                    pg_id: route.pg,
                    checksum: checksum::crc64::checksum(&body),
                    command: &body,
                },
                cutoff,
            )
            .unwrap();
            assert!(renewed.request.decode_response(&crossed).is_ok());
            assert!(self
                .borrow_abandoned_part_preparation(
                    &session, admission, route.pg, &request, &crossed
                )
                .is_err());
            drop(inspect().unwrap());
        }
        let mut logical = wire::decode_request(&request).unwrap();
        logical.route.deadline.portable_wall_valid_until_ms += 10_000;
        let crossed = wire::encode_request(logical).unwrap();
        assert!(self
            .borrow_abandoned_part_preparation(
                &session,
                admission,
                route.pg,
                crossed.bytes(),
                &response
            )
            .is_err());
        drop(inspect().unwrap());

        if case == "parked-expiry" {
            // Expire ONLY the original receiver attempt; the wire and route
            // fences remain valid. A newly decoded query cannot renew it.
            if let Some(wait) = bounds.1.checked_duration_since(Instant::now()) {
                std::thread::sleep(wait);
            }
            renewed.require_valid().unwrap();
            let error = inspect().err().expect("retained local deadline renewed");
            assert!(
                error.message.contains("retained preparation cutoff"),
                "{error:?}"
            );
            let held = &session.metadata_command_guards[&route.pg];
            let slot = held.abandoned_part_preparation.borrow();
            let original = slot.as_ref().unwrap();
            assert_eq!(
                (original.query_deadline, original.deadline, original.cutoff),
                bounds
            );
            assert_eq!(original.response, response);
            return;
        }

        // Even test-only movement of the opaque owner into a new held section
        // must fail: equal node/PG/epoch and the same session object are not identity.
        assert!(Instant::now() < bounds.1);
        let stolen = session.metadata_command_guards[&route.pg]
            .abandoned_part_preparation
            .borrow_mut()
            .take()
            .unwrap();
        session.release_metadata_command_pg_lock(route.pg);
        session
            .acquire_metadata_command_pg_lock(
                &self.metadata_command_locks,
                route.node,
                StorageNodeMetadataCommandLockBinding {
                    pg_id: route.pg,
                    cluster_epoch: route.epoch,
                    authority: StorageNodeMetadataCommandLockAuthority::CurrentPrimary,
                },
                None,
            )
            .unwrap();
        assert!(
            self.borrow_abandoned_part_preparation(
                &session, admission, route.pg, &request, &response
            )
            .is_err(),
            "reopen recreated preparation"
        );
        *session.metadata_command_guards[&route.pg]
            .abandoned_part_preparation
            .borrow_mut() = Some(stolen);
        let error = self
            .borrow_abandoned_part_preparation(&session, admission, route.pg, &request, &response)
            .err()
            .unwrap();
        assert!(error.message.contains("subject/section"), "{error:?}");
        assert!(
            Instant::now() < bounds.1,
            "reconnect must fail before expiry"
        );
    }
}
