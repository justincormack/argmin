// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Non-displacing streamed publication across embedded and remote replicas.
use super::*;

#[test]
fn staging_stream_introduction_mixed_stream_multipart_overwrite_preserves_custody() {
    run_source(Fault::None, PublicationKind::StreamMultipartOverwrite, None);
}
#[test]
fn staging_stream_introduction_mixed_stream_multipart_overwrite_retries_apply() {
    run_source(
        Fault::ApplyReply,
        PublicationKind::StreamMultipartOverwrite,
        None,
    );
}
#[test]
fn staging_stream_introduction_mixed_stream_multipart_overwrite_reconfirms_release() {
    run_source(
        Fault::ReleaseReply,
        PublicationKind::StreamMultipartOverwrite,
        None,
    );
}
#[test]
fn staging_stream_introduction_mixed_stream_multipart_overwrite_retries_retirement() {
    run_source(
        Fault::Retirement,
        PublicationKind::StreamMultipartOverwrite,
        None,
    );
}
#[test]
fn staging_stream_introduction_mixed_stream_multipart_overwrite_reconfirms_retirement() {
    run_source(
        Fault::RetirementReply,
        PublicationKind::StreamMultipartOverwrite,
        None,
    );
}
#[test]
fn staging_stream_introduction_mixed_stream_multipart_overwrite_retries_reinspection() {
    run_source(
        Fault::Reinspection,
        PublicationKind::StreamMultipartOverwrite,
        None,
    );
}

#[test]
fn staging_stream_introduction_mixed_direct_multipart_overwrite_preserves_custody() {
    run_source(Fault::None, PublicationKind::DirectMultipartOverwrite, None);
}
#[test]
fn staging_stream_introduction_mixed_direct_multipart_overwrite_retries_apply() {
    run_source(
        Fault::ApplyReply,
        PublicationKind::DirectMultipartOverwrite,
        None,
    );
}
#[test]
fn staging_stream_introduction_mixed_direct_multipart_overwrite_reconfirms_release() {
    run_source(
        Fault::ReleaseReply,
        PublicationKind::DirectMultipartOverwrite,
        None,
    );
}
#[test]
fn staging_stream_introduction_mixed_direct_multipart_overwrite_retries_retirement() {
    run_source(
        Fault::Retirement,
        PublicationKind::DirectMultipartOverwrite,
        None,
    );
}
#[test]
fn staging_stream_introduction_mixed_direct_multipart_overwrite_reconfirms_retirement() {
    run_source(
        Fault::RetirementReply,
        PublicationKind::DirectMultipartOverwrite,
        None,
    );
}
#[test]
fn staging_stream_introduction_mixed_direct_multipart_overwrite_retries_reinspection() {
    run_source(
        Fault::Reinspection,
        PublicationKind::DirectMultipartOverwrite,
        None,
    );
}

#[test]
fn staging_stream_introduction_mixed_completion_preserves_custody() {
    run_completion(Fault::None);
}
#[test]
fn staging_stream_introduction_mixed_completion_retries_apply() {
    run_completion(Fault::ApplyReply);
}
#[test]
fn staging_stream_introduction_mixed_completion_reconfirms_release() {
    run_completion(Fault::ReleaseReply);
}
#[test]
fn staging_stream_introduction_mixed_completion_retries_retirement() {
    run_completion(Fault::Retirement);
}
#[test]
fn staging_stream_introduction_mixed_completion_reconfirms_retirement() {
    run_completion(Fault::RetirementReply);
}
#[test]
fn staging_stream_introduction_mixed_completion_retries_reinspection() {
    run_completion(Fault::Reinspection);
}

fn run_completion(fault: Fault) {
    // Selected, omitted, unfinished empty, and never-created parts of the
    // completed upload must all fail before the waiting decision callback.
    for part in [None, Some(3), Some(7), Some(15), Some(19)] {
        run_source_relationship(fault, PublicationKind::Completion, None, part);
    }
}

#[test]
fn staging_stream_introduction_mixed_completion_overwrite_preserves_custody() {
    run_completion_overwrite(Fault::None);
}
#[test]
fn staging_stream_introduction_mixed_completion_overwrite_retries_apply() {
    run_completion_overwrite(Fault::ApplyReply);
}
#[test]
fn staging_stream_introduction_mixed_completion_overwrite_reconfirms_release() {
    run_completion_overwrite(Fault::ReleaseReply);
}
#[test]
fn staging_stream_introduction_mixed_completion_overwrite_retries_retirement() {
    run_completion_overwrite(Fault::Retirement);
}
#[test]
fn staging_stream_introduction_mixed_completion_overwrite_reconfirms_retirement() {
    run_completion_overwrite(Fault::RetirementReply);
}
#[test]
fn staging_stream_introduction_mixed_completion_overwrite_retries_reinspection() {
    run_completion_overwrite(Fault::Reinspection);
}

fn run_completion_overwrite(fault: Fault) {
    for part in [None, Some(3), Some(7), Some(15), Some(19)] {
        run_source_relationship(fault, PublicationKind::CompletionOverwrite, None, part);
    }
}

#[test]
fn staging_stream_introduction_mixed_completion_multipart_overwrite_preserves_custody() {
    run_multipart_overwrite(Fault::None);
}
#[test]
fn staging_stream_introduction_mixed_completion_multipart_overwrite_retries_apply() {
    run_multipart_overwrite(Fault::ApplyReply);
}
#[test]
fn staging_stream_introduction_mixed_completion_multipart_overwrite_reconfirms_release() {
    run_multipart_overwrite(Fault::ReleaseReply);
}
#[test]
fn staging_stream_introduction_mixed_completion_multipart_overwrite_retries_retirement() {
    run_multipart_overwrite(Fault::Retirement);
}
#[test]
fn staging_stream_introduction_mixed_completion_multipart_overwrite_reconfirms_retirement() {
    run_multipart_overwrite(Fault::RetirementReply);
}
#[test]
fn staging_stream_introduction_mixed_completion_multipart_overwrite_retries_reinspection() {
    run_multipart_overwrite(Fault::Reinspection);
}

fn run_multipart_overwrite(fault: Fault) {
    for part in [None, Some(3), Some(7), Some(15), Some(19)] {
        run_source_relationship(
            fault,
            PublicationKind::CompletionMultipartOverwrite,
            None,
            part,
        );
    }
}

#[test]
fn staging_stream_introduction_mixed_direct_overwrite_preserves_custody() {
    run_publication_kind(Fault::None, false, None, true, true);
}
#[test]
fn staging_stream_introduction_mixed_direct_overwrite_retries_apply() {
    run_publication_kind(Fault::ApplyReply, false, None, true, true);
}
#[test]
fn staging_stream_introduction_mixed_direct_overwrite_reconfirms_release() {
    run_publication_kind(Fault::ReleaseReply, false, None, true, true);
}
#[test]
fn staging_stream_introduction_mixed_direct_overwrite_retries_retirement() {
    run_publication_kind(Fault::Retirement, false, None, true, true);
}
#[test]
fn staging_stream_introduction_mixed_direct_overwrite_reconfirms_retirement() {
    run_publication_kind(Fault::RetirementReply, false, None, true, true);
}
#[test]
fn staging_stream_introduction_mixed_direct_overwrite_retries_reinspection() {
    run_publication_kind(Fault::Reinspection, false, None, true, true);
}

#[test]
fn staging_stream_introduction_mixed_stream_overwrite_preserves_custody() {
    run_publication_case(Fault::None, false, None, true);
}
#[test]
fn staging_stream_introduction_mixed_stream_overwrite_retries_apply() {
    run_publication_case(Fault::ApplyReply, false, None, true);
}
#[test]
fn staging_stream_introduction_mixed_stream_overwrite_reconfirms_release() {
    run_publication_case(Fault::ReleaseReply, false, None, true);
}
#[test]
fn staging_stream_introduction_mixed_stream_overwrite_retries_retirement() {
    run_publication_case(Fault::Retirement, false, None, true);
}
#[test]
fn staging_stream_introduction_mixed_stream_overwrite_reconfirms_retirement() {
    run_publication_case(Fault::RetirementReply, false, None, true);
}
#[test]
fn staging_stream_introduction_mixed_stream_overwrite_retries_reinspection() {
    run_publication_case(Fault::Reinspection, false, None, true);
}

#[test]
fn staging_stream_introduction_mixed_direct_publication_preserves_custody() {
    run_publication_kind(Fault::None, false, None, false, true);
}
#[test]
fn staging_stream_introduction_mixed_direct_publication_retries_apply() {
    run_publication_kind(Fault::ApplyReply, false, None, false, true);
}
#[test]
fn staging_stream_introduction_mixed_direct_publication_reconfirms_release() {
    run_publication_kind(Fault::ReleaseReply, false, None, false, true);
}
#[test]
fn staging_stream_introduction_mixed_direct_publication_retries_retirement() {
    run_publication_kind(Fault::Retirement, false, None, false, true);
}
#[test]
fn staging_stream_introduction_mixed_direct_publication_reconfirms_retirement() {
    run_publication_kind(Fault::RetirementReply, false, None, false, true);
}
#[test]
fn staging_stream_introduction_mixed_direct_publication_retries_reinspection() {
    run_publication_kind(Fault::Reinspection, false, None, false, true);
}

#[test]
fn staging_stream_introduction_mixed_stream_publication_classifies_multipart_reclaim() {
    let (i, initiation::PublicationEvidence::Object(evidence)) =
        initiation::stream_multipart_overwrite_inputs(StagingTarget::StreamPut, 0, false)
    else {
        unreachable!()
    };
    let before = i.f.observe();
    assert_eq!(
        i.f.context.terminal_slot_work(),
        crate::node_runtime::pg_store::payload_staging::TerminalSlotWork::StreamPutPublication
    );
    assert!(i
        .f
        .context
        .has_mixed_stream_introduction_contender_shape(&i.proof));
    let command = evidence.command();
    let MetadataCommandPayload::CommitDirectPutObject(commit) = command.payload() else {
        unreachable!()
    };
    assert!(
        matches!(&commit.stale_payload, Some(crate::metadata_command::ObjectPayloadReclaimCommand::Multipart(root)) if root.parts.len() == 2)
    );
    assert!(i.f.context.permits_stream_introduction_contender(&i.proof));
    assert!(i
        .f
        .context
        .has_mixed_stream_introduction_contender_shape(&i.proof));
    assert_eq!(i.f.observe(), before);
}
use crate::node_runtime::pg_store::payload_staging::tests::complete_publication::window_confirmation::direct_introduction::request::encryption::contender_drain::stream as encrypted_source;

#[test]
fn staging_stream_introduction_mixed_part_replacement_requires_coherent_command() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let mut i = inputs(target);
        i.proof.reservation_id = "replacement-waiter".into();
        i.proof.owner_token = "replacement-waiter-owner".into();
        for member in 0..5 {
            let node = i.f.map.node(NodeId::new(member)).unwrap().test_node();
            let pg = node
                .get_pg(topology().bucket_pg_for(&i.proof.bucket))
                .unwrap();
            terminal_release::seed_pg_reservations(&pg, &i.proof, None);
        }
        encrypted_source::part_payload::require_mixed_replacement_admission(
            &i.f,
            &i.request.key,
            &i.proof,
        );
    }
}

#[test]
fn staging_stream_introduction_mixed_first_part_rejects_displacement() {
    let (i, initiation::PublicationEvidence::Part(evidence)) =
        initiation::terminal_publication_inputs(StagingTarget::StreamPut, 0, false, true)
    else {
        unreachable!()
    };
    let before = i.f.observe();
    assert!(i
        .f
        .context
        .has_mixed_stream_introduction_contender_shape(&i.proof));
    for existing in [false, true] {
        let command = evidence.command();
        let mut payload = command.payload().clone();
        let MetadataCommandPayload::CommitStreamPart(commit) = &mut payload else {
            unreachable!()
        };
        if existing {
            commit.existing_part = Some(commit.part.clone());
        } else {
            commit.displaced_segments = commit.segments.clone();
        }
        let context = ContextualCommand::decode_field(
            MetadataCommandEnvelope::new(command.id(), payload),
            &[1, 0, 0],
            &topology(),
        )
        .unwrap();
        assert!(!context.has_mixed_stream_introduction_contender_shape(&i.proof));
        assert_eq!(i.f.observe(), before);
    }
}

#[test]
fn staging_stream_introduction_mixed_first_part_preserves_custody() {
    run_publication(Fault::None, true);
}
#[test]
fn staging_stream_introduction_mixed_first_part_retries_apply() {
    run_publication(Fault::ApplyReply, true);
}
#[test]
fn staging_stream_introduction_mixed_first_part_reconfirms_release() {
    run_publication(Fault::ReleaseReply, true);
}
#[test]
fn staging_stream_introduction_mixed_first_part_retries_retirement() {
    run_publication(Fault::Retirement, true);
}
#[test]
fn staging_stream_introduction_mixed_first_part_reconfirms_retirement() {
    run_publication(Fault::RetirementReply, true);
}
#[test]
fn staging_stream_introduction_mixed_first_part_retries_reinspection() {
    run_publication(Fault::Reinspection, true);
}

#[test]
fn staging_stream_introduction_mixed_stream_publication_rejects_unknown_operations() {
    let (i, evidence) = initiation::publication_inputs(StagingTarget::StreamPut, 0, false);
    let before = i.f.observe();
    let proof = evidence.proof();
    let command = evidence.command();
    assert!(i
        .f
        .context
        .has_mixed_stream_introduction_contender_shape(&i.proof));
    for operation in ["unsupported-publication", "put-object-metadata"] {
        let mut payload = command.payload().clone();
        let MetadataCommandPayload::CommitDirectPutObject(commit) = &mut payload else {
            unreachable!()
        };
        commit.bucket_write_reservation.operation_kind = operation.into();
        let context = ContextualCommand::decode_field(
            MetadataCommandEnvelope::new(command.id(), payload),
            &[1, 0, 0],
            &topology(),
        )
        .unwrap();
        assert!(!context.permits_stream_introduction_contender(&i.proof));
        assert!(!context.has_mixed_stream_introduction_contender_shape(&i.proof));
        assert!(!context.has_mixed_stream_introduction_contender_shape(&proof));
        assert_eq!(i.f.observe(), before);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    None,
    ApplyReply,
    ReleaseReply,
    Retirement,
    RetirementReply,
    Reinspection,
}

macro_rules! related_part_cases {
    ($different:expr, $replacement:expr, $success:ident, $apply:ident, $release:ident, $retire:ident, $lost:ident, $reinspect:ident) => {
        #[test]
        fn $success() {
            run_publication_case(Fault::None, true, $different, $replacement);
        }
        #[test]
        fn $apply() {
            run_publication_case(Fault::ApplyReply, true, $different, $replacement);
        }
        #[test]
        fn $release() {
            run_publication_case(Fault::ReleaseReply, true, $different, $replacement);
        }
        #[test]
        fn $retire() {
            run_publication_case(Fault::Retirement, true, $different, $replacement);
        }
        #[test]
        fn $lost() {
            run_publication_case(Fault::RetirementReply, true, $different, $replacement);
        }
        #[test]
        fn $reinspect() {
            run_publication_case(Fault::Reinspection, true, $different, $replacement);
        }
    };
}

related_part_cases!(
    Some(false),
    false,
    staging_stream_introduction_mixed_first_part_same_part_preserves_custody,
    staging_stream_introduction_mixed_first_part_same_part_retries_apply,
    staging_stream_introduction_mixed_first_part_same_part_reconfirms_release,
    staging_stream_introduction_mixed_first_part_same_part_retries_retirement,
    staging_stream_introduction_mixed_first_part_same_part_reconfirms_retirement,
    staging_stream_introduction_mixed_first_part_same_part_retries_reinspection
);
related_part_cases!(
    Some(true),
    false,
    staging_stream_introduction_mixed_first_part_other_part_preserves_custody,
    staging_stream_introduction_mixed_first_part_other_part_retries_apply,
    staging_stream_introduction_mixed_first_part_other_part_reconfirms_release,
    staging_stream_introduction_mixed_first_part_other_part_retries_retirement,
    staging_stream_introduction_mixed_first_part_other_part_reconfirms_retirement,
    staging_stream_introduction_mixed_first_part_other_part_retries_reinspection
);

fn run(fault: Fault) {
    run_publication(fault, false);
}

related_part_cases!(
    None,
    true,
    staging_stream_introduction_mixed_part_replacement_preserves_custody,
    staging_stream_introduction_mixed_part_replacement_retries_apply,
    staging_stream_introduction_mixed_part_replacement_reconfirms_release,
    staging_stream_introduction_mixed_part_replacement_retries_retirement,
    staging_stream_introduction_mixed_part_replacement_reconfirms_retirement,
    staging_stream_introduction_mixed_part_replacement_retries_reinspection
);
related_part_cases!(
    Some(false),
    true,
    staging_stream_introduction_mixed_part_replacement_same_part_preserves_custody,
    staging_stream_introduction_mixed_part_replacement_same_part_retries_apply,
    staging_stream_introduction_mixed_part_replacement_same_part_reconfirms_release,
    staging_stream_introduction_mixed_part_replacement_same_part_retries_retirement,
    staging_stream_introduction_mixed_part_replacement_same_part_reconfirms_retirement,
    staging_stream_introduction_mixed_part_replacement_same_part_retries_reinspection
);
related_part_cases!(
    Some(true),
    true,
    staging_stream_introduction_mixed_part_replacement_other_part_preserves_custody,
    staging_stream_introduction_mixed_part_replacement_other_part_retries_apply,
    staging_stream_introduction_mixed_part_replacement_other_part_reconfirms_release,
    staging_stream_introduction_mixed_part_replacement_other_part_retries_retirement,
    staging_stream_introduction_mixed_part_replacement_other_part_reconfirms_retirement,
    staging_stream_introduction_mixed_part_replacement_other_part_retries_reinspection
);

fn run_publication(fault: Fault, part: bool) {
    run_related(fault, part, None);
}

fn run_related(fault: Fault, part: bool, different_part: Option<bool>) {
    run_publication_case(fault, part, different_part, false);
}

fn run_publication_case(fault: Fault, part: bool, different_part: Option<bool>, replacement: bool) {
    run_publication_kind(fault, part, different_part, replacement, false);
}

fn run_publication_kind(
    fault: Fault,
    part: bool,
    different_part: Option<bool>,
    replacement: bool,
    direct: bool,
) {
    let kind = match (direct, part, replacement) {
        (true, false, false) => PublicationKind::Direct,
        (true, false, true) => PublicationKind::DirectOverwrite,
        (false, true, false) => PublicationKind::Part,
        (false, true, true) => PublicationKind::PartReplacement,
        (false, false, false) => PublicationKind::Stream,
        (false, false, true) => PublicationKind::StreamOverwrite,
        (true, true, _) => unreachable!(),
    };
    run_source(fault, kind, different_part);
}

#[derive(Clone, Copy)]
enum PublicationKind {
    Direct,
    DirectOverwrite,
    DirectMultipartOverwrite,
    Part,
    PartReplacement,
    Stream,
    StreamOverwrite,
    StreamMultipartOverwrite,
    Completion,
    CompletionOverwrite,
    CompletionMultipartOverwrite,
}

fn run_source(fault: Fault, kind: PublicationKind, different_part: Option<bool>) {
    run_source_relationship(fault, kind, different_part, None);
}

fn run_source_relationship(
    fault: Fault,
    kind: PublicationKind,
    different_part: Option<bool>,
    completed_upload_part: Option<u32>,
) {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        if (different_part.is_some() || completed_upload_part.is_some())
            && matches!(target, StagingTarget::StreamPut)
        {
            continue;
        }
        for tls in [false, true] {
            for first in [0, 2] {
                let (mut i, evidence) = match kind {
                    PublicationKind::Direct => {
                        initiation::direct_publication_inputs(target.clone(), first, tls)
                    }
                    PublicationKind::DirectOverwrite => {
                        initiation::direct_overwrite_inputs(target.clone(), first, tls)
                    }
                    PublicationKind::DirectMultipartOverwrite => {
                        initiation::direct_multipart_overwrite_inputs(target.clone(), first, tls)
                    }
                    PublicationKind::Part => {
                        initiation::terminal_publication_inputs(target.clone(), first, tls, true)
                    }
                    PublicationKind::PartReplacement => {
                        initiation::replacement_inputs(target.clone(), first, tls)
                    }
                    PublicationKind::Stream => {
                        initiation::terminal_publication_inputs(target.clone(), first, tls, false)
                    }
                    PublicationKind::StreamOverwrite => {
                        initiation::stream_overwrite_inputs(target.clone(), first, tls)
                    }
                    PublicationKind::StreamMultipartOverwrite => {
                        initiation::stream_multipart_overwrite_inputs(target.clone(), first, tls)
                    }
                    PublicationKind::Completion => {
                        initiation::completion_inputs(target.clone(), first, tls)
                    }
                    PublicationKind::CompletionOverwrite => {
                        initiation::completion_overwrite_inputs(target.clone(), first, tls)
                    }
                    PublicationKind::CompletionMultipartOverwrite => {
                        initiation::completion_multipart_overwrite_inputs(
                            target.clone(),
                            first,
                            tls,
                        )
                    }
                };
                let original_upload = i.upload.clone();
                if let initiation::PublicationEvidence::Completion(completion) = &evidence {
                    let MetadataCommandPayload::CommitMultipartObject(command) =
                        completion.command().payload()
                    else {
                        unreachable!()
                    };
                    if let Some(upload) = &i.upload {
                        assert_ne!(command.upload_id, upload.upload_id);
                    }
                    if let Some(part) = completed_upload_part {
                        i.upload = Some(completion.bind_waiter(&mut i.request, part));
                        assert!(
                            matches!(&i.request.target, crate::StreamUploadTarget::UploadPart { upload_id, part_number }
                            if upload_id == &command.upload_id && *part_number == part)
                        );
                    }
                }
                if let Some(different) = different_part {
                    let initiation::PublicationEvidence::Part(part) = &evidence else {
                        unreachable!()
                    };
                    i.upload = Some(part.bind_waiter(&mut i.request, different));
                }
                if let initiation::PublicationEvidence::Part(part) = &evidence {
                    let MetadataCommandPayload::CommitStreamPart(command) =
                        part.command().payload()
                    else {
                        unreachable!()
                    };
                    if let Some(different) = different_part {
                        assert_eq!(i.upload.as_ref(), Some(&command.upload));
                        assert!(
                            matches!(&i.request.target, crate::StreamUploadTarget::UploadPart { upload_id, part_number } if upload_id == &command.upload.upload_id && *part_number == 3 + u32::from(different))
                        );
                    } else if let Some(upload) = &i.upload {
                        assert_ne!(upload.upload_id, command.upload.upload_id);
                    }
                }
                let id = i.f.context.id();
                let proof = evidence.proof();
                assert!(i
                    .f
                    .context
                    .has_mixed_stream_introduction_contender_shape(&i.proof));
                assert!(!i
                    .f
                    .context
                    .has_mixed_stream_introduction_contender_shape(&proof));
                let mut renewed = proof.clone();
                renewed.lease_deadline += 1;
                assert!(!i
                    .f
                    .context
                    .has_mixed_stream_introduction_contender_shape(&renewed));
                // The preparation already installed the exact pending context.
                assert_eq!(slot_count(&i), 1);
                let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
                let shadows = i.f.shadows();
                let baseline = reservations(&i)
                    .into_iter()
                    .filter(|r| !proof.matches_record(r))
                    .collect::<Vec<_>>();
                let admission = i.f.handle.admit_current_route().unwrap();
                with_scope(&i, &admission, |scope| {
                    let route = admission.embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch()).unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let held = reservations(&i);
                    assert!(held.iter().any(|r| proof.matches_record(r)));
                    let waiting = scope.introduction_subject(&section).unwrap().1.clone();
                    let expected = held.iter().filter(|r| !proof.matches_record(r)).cloned().collect::<Vec<_>>();
                    let replicas: Vec<_> = i.f.remote.iter().rev().map(|p| p.client.as_ref()).collect();
                    let calls = (fault == Fault::ApplyReply).then(|| fault_apply(i.f.remote(NodeId::new(first)).unwrap(), true));
                    let drain = section.inspect_request_stream_introduction_contender(scope).unwrap().into_mixed_drain(&replicas).unwrap_or_else(|e| panic!("{}", e.error()));
                    let mut interrupted = 0;
                    let result = if fault == Fault::ReleaseReply {
                        crate::node_runtime::pg_store::CompleteTerminalHandoff::test_with_lost_reservation_release_reply(|| drain.finish_mixed(&replicas))
                    } else {
                        drain.test_finish_mixed(&replicas, |phase, point| {
                            if (fault == Fault::Retirement && (phase, point) == ("retirement", "before-delete"))
                                || (fault == Fault::RetirementReply && (phase, point) == ("retirement", "after-commit"))
                                || (fault == Fault::Reinspection && (phase, point) == ("reinspection", "before")) {
                                interrupted += 1;
                                return Err(StoreError::RouteCapabilitySubjectMismatch { operation: "mixed publication interruption" });
                            }
                            Ok(())
                        })
                    };
                    let ready = if fault == Fault::None { result.unwrap_or_else(|e| panic!("{}", e.error())) } else {
                        let failure = result.err().expect("injected failure");
                        if let Some(calls) = &calls { assert_eq!(calls.load(Ordering::SeqCst), 1); }
                        else if fault == Fault::ReleaseReply { assert!(failure.test_has_lost_release_reply()); }
                        else { assert_eq!(interrupted, 1); assert!(failure.error().to_string().contains("mixed publication interruption")); }
                        assert_eq!(reservations(&i), if fault == Fault::ApplyReply { held.clone() } else { expected.clone() });
                        for member in 0..5 {
                            let applied = fault != Fault::ApplyReply || member <= first || (first != 0 && member == 4);
                            assert_eq!(index(&i, member), id.log_index().get() - u64::from(!applied));
                            evidence.require(&i.f, member, applied);
                        }
                        assert_eq!(slot_count(&i), u64::from(!matches!(fault, Fault::RetirementReply | Fault::Reinspection)));
                        let before = i.f.observe();
                        let (mut releases, mut retirements, mut reinspections) = (0, 0, 0);
                        let ready = failure.test_retry_mixed(&replicas, |phase, point| {
                            assert_ne!(phase, "marker");
                            if fault != Fault::ApplyReply { assert!(!matches!(phase, "application" | "remote application")); }
                            if (phase, point) == ("release", "before") { releases += 1; }
                            if (phase, point) == ("retirement", "before-delete") { retirements += 1; }
                            if (phase, point) == ("reinspection", "before") { reinspections += 1; }
                            Ok(())
                        }).unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(releases, usize::from(matches!(fault, Fault::ApplyReply | Fault::ReleaseReply)));
                        assert_eq!(retirements, usize::from(fault != Fault::Reinspection));
                        assert_eq!(reinspections, 1);
                        if fault == Fault::Reinspection { assert_eq!(i.f.observe(), before); }
                        if let Some(calls) = calls { assert_eq!(calls.load(Ordering::SeqCst), 2); }
                        ready
                    };
                    assert_eq!(slot_count(&i), 0);
                    assert_eq!(reservations(&i), expected);
                    assert!(expected.iter().any(|r| waiting.matches_record(r)));
                    for member in 0..5 {
                        evidence.require(&i.f, member, true);
                        let node = i.f.node(NodeId::new(member));
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        assert!(pg.get_stream_upload(&i.request.session_id).is_err());
                        if let Some(upload) = &i.upload {
                            if completed_upload_part.is_some() {
                                assert!(matches!(pg.get_multipart_upload(&upload.upload_id), Err(crate::MetadataError::NoSuchUpload { ref upload_id }) if upload_id == &upload.upload_id.to_string()));
                            } else { assert_eq!(&pg.get_multipart_upload(&upload.upload_id).unwrap(), upload); }
                        }
                        if let Some(upload) = &original_upload { assert_eq!(&pg.get_multipart_upload(&upload.upload_id).unwrap(), upload); }
                    }
                    let before = i.f.observe();
                    let mut decisions = 0;
                    let object = evidence.expected();
                    let result = ready.prepare_if(None, |snapshot| {
                        decisions += 1;
                        match snapshot {
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => assert_eq!(current, object.as_ref().filter(|object| matches!(object, crate::StoredObject::Live(live) if live.key == i.request.key))),
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, part_number } => {
                                assert_eq!(Some(upload), i.upload.as_ref());
                                assert!(matches!(i.request.target, crate::StreamUploadTarget::UploadPart { part_number: expected, .. } if expected == part_number));
                            }
                        }
                        Err::<(), _>("waiting publication decision declines")
                    });
                    if completed_upload_part.is_some() {
                        let upload = i.upload.as_ref().unwrap();
                        assert!(matches!(result, Err(crate::node_runtime::pg_store::StreamIntroductionError::Metadata(crate::MetadataError::NoSuchUpload { ref upload_id })) if upload_id == &upload.upload_id.to_string()));
                        assert_eq!(decisions, 0);
                    } else {
                        assert!(matches!(result, Ok(Err("waiting publication decision declines"))));
                        assert_eq!(decisions, 1);
                    }
                    assert_eq!(i.f.observe(), before);
                    assert_eq!(reservations(&i), expected);
                    assert!(section.inspect_request_stream_introduction_contender(scope).is_err());
                    Ok(())
                }).unwrap().unwrap();
                assert_eq!(reservations(&i), baseline);
                assert_eq!(i.f.shadows(), shadows);
                for member in 0..5 {
                    evidence.require(&i.f, member, true);
                }
            }
        }
    }
}

#[test]
fn staging_stream_introduction_mixed_stream_publication_preserves_custody() {
    run(Fault::None);
}
#[test]
fn staging_stream_introduction_mixed_stream_publication_retries_apply() {
    run(Fault::ApplyReply);
}
#[test]
fn staging_stream_introduction_mixed_stream_publication_reconfirms_release() {
    run(Fault::ReleaseReply);
}
#[test]
fn staging_stream_introduction_mixed_stream_publication_retries_retirement() {
    run(Fault::Retirement);
}
#[test]
fn staging_stream_introduction_mixed_stream_publication_reconfirms_retirement() {
    run(Fault::RetirementReply);
}
#[test]
fn staging_stream_introduction_mixed_stream_publication_retries_reinspection() {
    run(Fault::Reinspection);
}
