// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Abstract completion installation boundary. One active part, one possible
//! preparation and delivery, one completion command, and one epoch replacement.
//! The production race and startup tests exercise the corresponding boundaries.

use crate::bounded_explorer::{explore, Checks, Exploration, Termination};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    None,
    PrepareAfterInstall,
    LosePendingOnReplacement,
    RetireBeforeCleanup,
    SkipReplacementDuringCleanup,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Action {
    Prepare,
    Install,
    Apply,
    Deliver,
    Clean,
    Retire,
    ReplaceEpoch,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
struct State {
    prepared: bool,
    prepare_attempted: bool,
    preparation_rejected: bool,
    installed_snapshot: Option<bool>,
    applied: bool,
    delivery_attempted: bool,
    payload_present: bool,
    cleanup_pending: bool,
    publication_closed: bool,
    retired: bool,
    replacement_attempted: bool,
    rejected_before_apply: bool,
    rejected_during_cleanup: bool,
    replacement_accepted: bool,
}

impl State {
    fn successors(self, fault: Fault) -> Vec<(Action, Self)> {
        let mut next = Vec::new();
        if !self.prepare_attempted && !self.applied {
            let blocked = self.installed_snapshot.is_some() && fault != Fault::PrepareAfterInstall;
            next.push((
                Action::Prepare,
                Self {
                    prepare_attempted: true,
                    prepared: !blocked,
                    preparation_rejected: blocked,
                    ..self
                },
            ));
        }
        if self.installed_snapshot.is_none() && !self.applied && !self.replacement_accepted {
            next.push((
                Action::Install,
                Self {
                    installed_snapshot: Some(self.prepared),
                    ..self
                },
            ));
        }
        if self.installed_snapshot == Some(self.prepared) && !self.applied {
            next.push((
                Action::Apply,
                Self {
                    applied: true,
                    cleanup_pending: self.prepared,
                    ..self
                },
            ));
        }
        if self.prepared && !self.delivery_attempted {
            next.push((
                Action::Deliver,
                Self {
                    delivery_attempted: true,
                    payload_present: !self.publication_closed,
                    ..self
                },
            ));
        }
        if self.applied && self.cleanup_pending {
            next.push((
                Action::Clean,
                Self {
                    cleanup_pending: false,
                    publication_closed: true,
                    payload_present: false,
                    ..self
                },
            ));
        }
        if self.applied
            && !self.retired
            && (!self.cleanup_pending || fault == Fault::RetireBeforeCleanup)
        {
            next.push((
                Action::Retire,
                Self {
                    retired: true,
                    ..self
                },
            ));
        }
        if self.installed_snapshot.is_some()
            && !self.retired
            && !self.replacement_attempted
            && (fault != Fault::SkipReplacementDuringCleanup || !self.applied)
        {
            let lost = fault == Fault::LosePendingOnReplacement;
            next.push((
                Action::ReplaceEpoch,
                Self {
                    replacement_attempted: true,
                    rejected_before_apply: !lost && !self.applied,
                    rejected_during_cleanup: !lost && self.applied && self.cleanup_pending,
                    replacement_accepted: lost,
                    installed_snapshot: if lost { None } else { self.installed_snapshot },
                    cleanup_pending: if lost { false } else { self.cleanup_pending },
                    ..self
                },
            ));
        }
        next
    }

    fn inspect(self) -> Checks {
        let failure = if self
            .installed_snapshot
            .is_some_and(|snapshot| snapshot != self.prepared)
        {
            Some("installed completion snapshot cannot be invalidated by preparation")
        } else if self.replacement_accepted && !self.retired {
            Some("replacement cannot discard an unfinished completion command")
        } else if self.retired && self.cleanup_pending {
            Some("completion cannot retire before physical cleanup")
        } else if self.applied && !self.cleanup_pending && self.payload_present {
            Some("completed cleanup leaves no payload under a live grant")
        } else {
            None
        };
        let mut witnesses = Vec::new();
        if self.prepared && self.installed_snapshot == Some(true) && !self.applied {
            witnesses.push("preparation precedes installation");
        }
        if self.preparation_rejected {
            witnesses.push("installation closes preparation");
        }
        if self.rejected_before_apply {
            witnesses.push("replacement between install and apply is blocked");
        }
        if self.rejected_during_cleanup {
            witnesses.push("replacement during applied cleanup is blocked");
        }
        if self.retired && self.publication_closed {
            witnesses.push("cleanup precedes terminal retirement");
        }
        Checks { failure, witnesses }
    }
}

fn run(fault: Fault) -> Exploration<State, Action> {
    explore(
        [State::default()],
        &[
            "preparation precedes installation",
            "installation closes preparation",
            "replacement between install and apply is blocked",
            "replacement during applied cleanup is blocked",
            "cleanup precedes terminal retirement",
        ],
        |state| state.successors(fault),
        |state| state.inspect(),
        2_000,
    )
}

#[test]
fn completion_installation_model_preserves_cleanup_across_epoch_replacement() {
    run(Fault::None).assert_complete();
    let missing_cleanup_replacement = run(Fault::SkipReplacementDuringCleanup);
    assert_eq!(
        missing_cleanup_replacement.termination,
        Termination::Complete
    );
    assert!(missing_cleanup_replacement
        .witness("replacement between install and apply is blocked")
        .is_some());
    assert!(missing_cleanup_replacement
        .witness("replacement during applied cleanup is blocked")
        .is_none());
    for fault in [
        Fault::PrepareAfterInstall,
        Fault::LosePendingOnReplacement,
        Fault::RetireBeforeCleanup,
    ] {
        let result = run(fault);
        assert!(
            matches!(result.termination, Termination::Violation { .. }),
            "{fault:?} must produce a counterexample"
        );
    }
}
