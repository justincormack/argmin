// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Completion transfers selected payload references and retains cleanup for
//! omitted committed parts and active prepared parts. Each payload has a file
//! and an acknowledgement participant under the same publication cutoff.

use crate::bounded_explorer::{explore, Checks, Exploration, Termination};

const BOTH: u8 = 0b11;
const CUTOFF: u8 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    None,
    DropOmittedOwner,
    DropActiveOwner,
    DropOwnersOnRestart,
    ForgetOmittedCutoff,
    ForgetActiveCutoff,
    RetireAfterOneParticipant,
    DeleteSelectedPart,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct State {
    tick: u8,
    completed: bool,
    restarted: bool,
    selected_present: u8,
    omitted_present: u8,
    active_present: u8,
    omitted_closed: u8,
    active_closed: u8,
    omitted_cleaned: u8,
    active_cleaned: u8,
    omitted_delivered: u8,
    active_delivered: u8,
    omitted_rejected: u8,
    active_rejected: u8,
    omitted_retired: bool,
    active_retired: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Action {
    Complete,
    Restart,
    Tick,
    CleanOmitted(u8),
    CleanActive(u8),
    DeliverOmitted(u8),
    DeliverActive(u8),
    RetireOmitted,
    RetireActive,
}

impl State {
    const INITIAL: Self = Self {
        tick: 0,
        completed: false,
        restarted: false,
        selected_present: BOTH,
        omitted_present: BOTH,
        active_present: 0,
        omitted_closed: 0,
        active_closed: 0,
        omitted_cleaned: 0,
        active_cleaned: 0,
        omitted_delivered: 0,
        active_delivered: 0,
        omitted_rejected: 0,
        active_rejected: 0,
        omitted_retired: false,
        active_retired: false,
    };

    fn successors(self, fault: Fault) -> Vec<(Action, Self)> {
        let mut next = Vec::new();
        if self.tick < CUTOFF {
            next.push((
                Action::Tick,
                Self {
                    tick: self.tick + 1,
                    ..self
                },
            ));
        }
        if !self.completed {
            next.push((
                Action::Complete,
                Self {
                    completed: true,
                    omitted_retired: fault == Fault::DropOmittedOwner,
                    active_retired: fault == Fault::DropActiveOwner,
                    selected_present: if fault == Fault::DeleteSelectedPart {
                        BOTH & !1
                    } else {
                        BOTH
                    },
                    ..self
                },
            ));
        } else {
            if !self.restarted {
                next.push((
                    Action::Restart,
                    Self {
                        restarted: true,
                        omitted_retired: self.omitted_retired
                            || fault == Fault::DropOwnersOnRestart,
                        active_retired: self.active_retired || fault == Fault::DropOwnersOnRestart,
                        ..self
                    },
                ));
            }
            for participant in [1, 2] {
                if !self.omitted_retired && self.omitted_cleaned & participant == 0 {
                    next.push((
                        Action::CleanOmitted(participant),
                        Self {
                            omitted_closed: if self.tick < CUTOFF
                                && fault != Fault::ForgetOmittedCutoff
                            {
                                self.omitted_closed | participant
                            } else {
                                self.omitted_closed
                            },
                            omitted_cleaned: self.omitted_cleaned | participant,
                            omitted_present: self.omitted_present & !participant,
                            ..self
                        },
                    ));
                }
                if !self.active_retired && self.active_cleaned & participant == 0 {
                    next.push((
                        Action::CleanActive(participant),
                        Self {
                            active_closed: if self.tick < CUTOFF
                                && fault != Fault::ForgetActiveCutoff
                            {
                                self.active_closed | participant
                            } else {
                                self.active_closed
                            },
                            active_cleaned: self.active_cleaned | participant,
                            active_present: self.active_present & !participant,
                            ..self
                        },
                    ));
                }
            }
            let can_retire = |cleaned: u8| {
                cleaned == BOTH || (fault == Fault::RetireAfterOneParticipant && cleaned != 0)
            };
            if !self.omitted_retired && can_retire(self.omitted_cleaned) {
                next.push((
                    Action::RetireOmitted,
                    Self {
                        omitted_retired: true,
                        ..self
                    },
                ));
            }
            if !self.active_retired && can_retire(self.active_cleaned) {
                next.push((
                    Action::RetireActive,
                    Self {
                        active_retired: true,
                        ..self
                    },
                ));
            }
        }
        for participant in [1, 2] {
            if self.omitted_delivered & participant == 0 {
                let accepted = self.tick < CUTOFF && self.omitted_closed & participant == 0;
                next.push((
                    Action::DeliverOmitted(participant),
                    Self {
                        omitted_delivered: self.omitted_delivered | participant,
                        omitted_present: if accepted {
                            self.omitted_present | participant
                        } else {
                            self.omitted_present
                        },
                        omitted_rejected: if accepted {
                            self.omitted_rejected
                        } else {
                            self.omitted_rejected | participant
                        },
                        ..self
                    },
                ));
            }
            if self.active_delivered & participant == 0 {
                let accepted = self.tick < CUTOFF && self.active_closed & participant == 0;
                next.push((
                    Action::DeliverActive(participant),
                    Self {
                        active_delivered: self.active_delivered | participant,
                        active_present: if accepted {
                            self.active_present | participant
                        } else {
                            self.active_present
                        },
                        active_rejected: if accepted {
                            self.active_rejected
                        } else {
                            self.active_rejected | participant
                        },
                        ..self
                    },
                ));
            }
        }
        next
    }

    fn inspect(self) -> Checks {
        if self.selected_present != BOTH {
            return Checks {
                failure: Some("completion preserves selected part participants"),
                ..Checks::default()
            };
        }
        if self.completed {
            for (retired, cleaned, present, closed) in [
                (
                    self.omitted_retired,
                    self.omitted_cleaned,
                    self.omitted_present,
                    self.omitted_closed,
                ),
                (
                    self.active_retired,
                    self.active_cleaned,
                    self.active_present,
                    self.active_closed,
                ),
            ] {
                if cleaned & present != 0 {
                    return Checks {
                        failure: Some("cleaned participants remain absent"),
                        ..Checks::default()
                    };
                }
                if retired
                    && (cleaned != BOTH || present != 0 || (self.tick < CUTOFF && closed != BOTH))
                {
                    return Checks {
                        failure: Some(
                            "completion cleanup owner retires only after confirmed exclusion",
                        ),
                        ..Checks::default()
                    };
                }
            }
        }
        let mut witnesses = Vec::new();
        if self.completed && !self.omitted_retired && !self.active_retired {
            witnesses.push("completion retains both cleanup owners");
        }
        if self.restarted && !self.omitted_retired && !self.active_retired {
            witnesses.push("restart retains completion cleanup");
        }
        if self.completed
            && self.tick < CUTOFF
            && self.omitted_rejected == BOTH
            && self.active_rejected == BOTH
        {
            witnesses.push("both delayed effects rejected before cutoff");
        }
        if self.omitted_retired
            && self.active_retired
            && self.omitted_cleaned == BOTH
            && self.active_cleaned == BOTH
        {
            witnesses.push("both cleanup owners retire after confirmation");
        }
        Checks {
            witnesses,
            ..Checks::default()
        }
    }
}

fn run(fault: Fault) -> Exploration<State, Action> {
    explore(
        [State::INITIAL],
        &[
            "completion retains both cleanup owners",
            "restart retains completion cleanup",
            "both delayed effects rejected before cutoff",
            "both cleanup owners retire after confirmation",
        ],
        |state| state.successors(fault),
        |state| state.inspect(),
        100_000,
    )
}

#[test]
fn multipart_completion_cleanup_model_retains_selected_and_unselected_responsibility() {
    run(Fault::None).assert_complete();
    for fault in [
        Fault::DropOmittedOwner,
        Fault::DropActiveOwner,
        Fault::DropOwnersOnRestart,
        Fault::ForgetOmittedCutoff,
        Fault::ForgetActiveCutoff,
        Fault::RetireAfterOneParticipant,
        Fault::DeleteSelectedPart,
    ] {
        let result = run(fault);
        assert!(
            matches!(result.termination, Termination::Violation { .. }),
            "{fault:?} must produce a counterexample"
        );
    }
}
