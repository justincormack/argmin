// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

macro_rules! check_request_remote_loop {
    ($f:ident, $primary:ident, $witness:ident, $ready:ident, $held:ident, $input:ident, $owner:ident, $fixture:ident, $wrap:ident, $stored:ident, $plaintext:ident, $case:ident) => {{
        let contender = if matches!($case, "loop-contender" | "loop-lost-contender") {
            let node = $f.node($primary.node);
            let pg = node.get_pg($owner.subject.object_pg.get()).unwrap();
            let command = complete_node_startup::next(&pg, $owner.subject.originating_epoch);
            let id = command.id();
            complete_pending::install(&mut command.into_submission(), &pg).unwrap();
            Some(id)
        } else {
            None
        };
        let installs = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&installs);
        let lose = $case == "loop-lost-install";
        let lose_contender = $case == "loop-lost-contender";
        let marker_lost = std::sync::atomic::AtomicBool::new(false);
        $primary
            .server
            .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                let lose_install = kind == Kind::StagingDirectInstall
                    && observed.fetch_add(1, Ordering::SeqCst) == 0
                    && lose;
                let lose_marker = kind == Kind::MetadataCommandPublicationStart
                    && lose_contender
                    && !marker_lost.swap(true, Ordering::SeqCst);
                if lose_install || lose_marker {
                    frame.payload = rpc::encode_storage_rpc_success_response(&[0xff]);
                    rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true)
                        .unwrap();
                }
            }));
        let decisions = std::cell::Cell::new(0);
        let request = $ready.into_request($input, |snapshot| {
            decisions.set(decisions.get() + 1);
            assert!(snapshot.existing_etag.is_none());
            Ok::<_, &'static str>(())
        });
        let clients = [&*$witness.client];
        let result = request.advance_remote(&$primary.client, &$held, &clients);
        let step = if lose || lose_contender {
            let failure = result.err().expect("stop on first lost reply");
            assert!(failure.storage_error().is_some());
            assert_eq!(decisions.get(), usize::from(lose));
            assert_eq!(installs.load(Ordering::SeqCst), usize::from(lose));
            failure
                .retry_remote(&$primary.client, &$held, &clients)
                .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
        } else {
            result.unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
        };
        let step = if let Some(id) = contender {
            let request = step
                .into_outcome_or_reinspection()
                .expect_err("yield after exactly one contender");
            assert_eq!(decisions.get(), 0);
            assert_eq!(installs.load(Ordering::SeqCst), 0);
            for n in 0..5 {
                assert_eq!(
                    $f.node(NodeId::new(n))
                        .get_pg(id.pg_id().get())
                        .unwrap()
                        .metadata_command_replica_state()
                        .unwrap()
                        .applied_log_index,
                    id.log_index().get()
                );
            }
            request
                .advance_remote(&$primary.client, &$held, &clients)
                .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
        } else {
            step
        };
        let outcome = step
            .into_outcome_or_reinspection()
            .ok()
            .expect("own request completed");
        assert_eq!(
            decisions.get(),
            1,
            "uncertain retry never replaces request decision"
        );
        assert_eq!(installs.load(Ordering::SeqCst), if lose { 2 } else { 1 });
        $stored.truncate($fixture.storage_bytes.len());
        for n in 0..5 {
            let node = $f.node(NodeId::new(n));
            let pg = node.get_pg($owner.subject.object_pg.get()).unwrap();
            let StoredObject::Live(row) = pg
                .get_object_version(
                    &$owner.subject.bucket,
                    &$owner.subject.key,
                    crate::VersionId::Null,
                )
                .unwrap()
            else {
                panic!("live")
            };
            assert_eq!(row.size, outcome.live_size);
            assert_eq!(row.encryption, outcome.encryption);
            assert_eq!(row.generation_id, $owner.subject.payload_generation);
            assert_eq!(
                $fixture.open_committed_payload(&row.encryption, &$wrap, &$stored),
                $plaintext
            );
        }
    }};
}

#[test]
fn staging_direct_request_loop_installed_unix_tls_completes_yields_and_retries_exact_install() {
    for case in [
        "loop-clear",
        "loop-contender",
        "loop-lost-install",
        "loop-lost-contender",
    ] {
        super::encrypted_request_with_driver(true, None, true, Some(case));
    }
}
