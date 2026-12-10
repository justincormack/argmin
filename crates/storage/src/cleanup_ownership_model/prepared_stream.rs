// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One issued slot and independent file and acknowledgement participants.
//! Delivery and revocation/deletion each represent an effect under the same
//! participant guard. A single issuer restart preserves durable custody.

use crate::bounded_explorer::{explore, Checks, Exploration, Termination};

const ISSUER_DEADLINE: u8 = 1;
const PUBLICATION_DEADLINE: u8 = 2;
const BOTH_PARTICIPANTS: u8 = 0b11;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    None,
    RecordIssuerDeadline,
    DropPreparedSlotOnAbort,
    DropPendingAbortOnReopen,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Custody {
    Unissued,
    Prepared { cutoff: u8 },
    PendingAbort { cutoff: u8 },
    Finished,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct State {
    custody: Custody,
    tick: u8,
    delivered: u8,
    present: u8,
    closed: u8,
    cleaned: u8,
    rejected: u8,
    delivered_after_issuer_expiry: bool,
    offline: bool,
    restarted: bool,
    reopened_pending_abort: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Action {
    Prepare,
    Abort,
    Deliver(u8),
    CloseAndDelete(u8),
    FinishAbort,
    Crash,
    Reopen,
    Tick,
}

impl State {
    const INITIAL: Self = Self {
        custody: Custody::Unissued,
        tick: 0,
        delivered: 0,
        present: 0,
        closed: 0,
        cleaned: 0,
        rejected: 0,
        delivered_after_issuer_expiry: false,
        offline: false,
        restarted: false,
        reopened_pending_abort: false,
    };

    fn successors(self, fault: Fault) -> Vec<(Action, Self)> {
        let mut next = Vec::new();
        if self.tick < PUBLICATION_DEADLINE {
            next.push((
                Action::Tick,
                Self {
                    tick: self.tick + 1,
                    ..self
                },
            ));
        }
        if !self.restarted && !self.offline {
            next.push((
                Action::Crash,
                Self {
                    offline: true,
                    ..self
                },
            ));
        }
        if self.offline {
            let custody = match self.custody {
                Custody::PendingAbort { .. } if fault == Fault::DropPendingAbortOnReopen => {
                    Custody::Finished
                }
                custody => custody,
            };
            next.push((
                Action::Reopen,
                Self {
                    custody,
                    offline: false,
                    restarted: true,
                    reopened_pending_abort: matches!(self.custody, Custody::PendingAbort { .. }),
                    ..self
                },
            ));
        } else {
            match self.custody {
                Custody::Unissued if self.tick < ISSUER_DEADLINE && !self.restarted => {
                    let cutoff = if fault == Fault::RecordIssuerDeadline {
                        ISSUER_DEADLINE
                    } else {
                        PUBLICATION_DEADLINE
                    };
                    next.push((
                        Action::Prepare,
                        Self {
                            custody: Custody::Prepared { cutoff },
                            ..self
                        },
                    ));
                }
                Custody::Unissued => {}
                Custody::Prepared { cutoff } => {
                    let custody = if fault == Fault::DropPreparedSlotOnAbort {
                        Custody::Finished
                    } else {
                        Custody::PendingAbort { cutoff }
                    };
                    next.push((Action::Abort, Self { custody, ..self }));
                }
                Custody::PendingAbort { cutoff } => {
                    // Once the delegation ends, the same guarded deletion also
                    // suffices without leaving an early revocation marker.
                    for participant in [1, 2] {
                        if self.cleaned & participant == 0 {
                            let closed = if self.tick < cutoff {
                                self.closed | participant
                            } else {
                                self.closed
                            };
                            next.push((
                                Action::CloseAndDelete(participant),
                                Self {
                                    closed,
                                    cleaned: self.cleaned | participant,
                                    present: self.present & !participant,
                                    ..self
                                },
                            ));
                        }
                    }
                    if self.cleaned == BOTH_PARTICIPANTS {
                        next.push((
                            Action::FinishAbort,
                            Self {
                                custody: Custody::Finished,
                                ..self
                            },
                        ));
                    }
                }
                Custody::Finished => {}
            }
        }
        for participant in [1, 2] {
            if self.custody != Custody::Unissued && self.delivered & participant == 0 {
                let mut state = Self {
                    delivered: self.delivered | participant,
                    ..self
                };
                if self.tick < PUBLICATION_DEADLINE && self.closed & participant == 0 {
                    state.present |= participant;
                    state.delivered_after_issuer_expiry |= self.tick >= ISSUER_DEADLINE;
                } else {
                    state.rejected |= participant;
                }
                next.push((Action::Deliver(participant), state));
            }
        }
        next
    }

    fn inspect(self) -> Checks {
        if self.custody == Custody::Finished
            && (self.cleaned != BOTH_PARTICIPANTS
                || self.present != 0
                || (self.tick < PUBLICATION_DEADLINE && self.closed != BOTH_PARTICIPANTS))
        {
            return Checks {
                failure: Some("abort completion requires absent payload and closed publication"),
                witnesses: Vec::new(),
            };
        }
        let mut witnesses = Vec::new();
        if self.delivered_after_issuer_expiry {
            witnesses.push("publication may outlive issuing route");
        }
        if self.reopened_pending_abort
            && self.custody == Custody::Finished
            && self.tick < PUBLICATION_DEADLINE
            && self.rejected == BOTH_PARTICIPANTS
        {
            witnesses.push("recovered abort rejects both delayed effects");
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
            "publication may outlive issuing route",
            "recovered abort rejects both delayed effects",
        ],
        |state| state.successors(fault),
        |state| state.inspect(),
        2_000,
    )
}

#[test]
fn prepared_stream_cleanup_model_retains_slot_across_abort_and_restart() {
    let safe = run(Fault::None);
    safe.assert_complete();
    for fault in [
        Fault::RecordIssuerDeadline,
        Fault::DropPreparedSlotOnAbort,
        Fault::DropPendingAbortOnReopen,
    ] {
        let result = run(fault);
        assert!(
            matches!(result.termination, Termination::Violation { .. }),
            "{fault:?} must produce a counterexample"
        );
    }
}
