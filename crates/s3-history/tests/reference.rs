// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Enumerate every three-attempt history up to renaming the attempt IDs.
//! The reference tries literal permutations and checks every pair for
//! real-time inversions. It shares no model or ordering code with the search.

use s3_history::{check, Event, Format, History, Outcome, Request, Verdict, DEFAULT_MAX_STATES};

#[derive(Clone, Copy, Debug)]
enum Case {
    Put(u8),
    Delete,
    LostPut(u8),
    LostDelete,
    Get(u8),
    Head(u8),
    Absent,
    Unsent,
}

const CASES: [Case; 10] = [
    Case::Put(1),
    Case::Put(2),
    Case::Delete,
    Case::LostPut(1),
    Case::LostDelete,
    Case::Get(1),
    Case::Get(2),
    Case::Head(1),
    Case::Absent,
    Case::Unsent,
];

impl Case {
    fn optional(self) -> bool {
        matches!(self, Self::LostPut(_) | Self::LostDelete)
    }

    fn request(self) -> Request {
        match self {
            Self::Put(x) | Self::LostPut(x) => Request::Put { body: vec![x] },
            Self::Delete | Self::LostDelete => Request::Delete {},
            Self::Get(_) | Self::Absent => Request::Get {},
            Self::Head(_) => Request::Head {},
            Self::Unsent => Request::Put { body: vec![2] },
        }
    }

    fn outcome(self) -> Outcome {
        let (status, body, length, etag, error) = match self {
            Self::Put(x) => (200, vec![], None, Some(x), None),
            Self::Get(x) => (200, vec![x], Some(1), Some(x), None),
            Self::Head(x) => (200, vec![], Some(1), Some(x), None),
            Self::Absent => (404, vec![], None, None, Some("NoSuchKey".into())),
            Self::Delete => (204, vec![], None, None, None),
            Self::LostPut(_) | Self::LostDelete => return Outcome::Lost {},
            Self::Unsent => return Outcome::Unsent {},
        };
        Outcome::Http {
            status,
            body,
            length,
            etag: etag.map(|x| x.to_string()),
            error,
        }
    }
}

fn valid(cases: &[Case; 3], events: &[usize; 6], order: &[usize]) -> bool {
    let mut stored = None;
    for (position, &i) in order.iter().enumerate() {
        for &j in &order[position + 1..] {
            if !cases[j].optional() && events[j + 3] < events[i] {
                return false;
            }
        }
        match cases[i] {
            Case::Put(x) | Case::LostPut(x) => stored = Some(x),
            Case::Delete | Case::LostDelete => stored = None,
            Case::Get(x) | Case::Head(x) if stored != Some(x) => return false,
            Case::Absent if stored.is_some() => return false,
            _ => (),
        }
    }
    true
}

fn compare(cases: [Case; 3], times: &[usize; 6]) {
    let mut events = Vec::new();
    for time in 0..6 {
        let event = times.iter().position(|t| *t == time).unwrap();
        let i = event % 3;
        let id = i as u64;
        if event < 3 {
            events.push(Event::Invoke {
                id,
                logical: id,
                frontend: "a".into(),
                bucket: "bucket".into(),
                key: "k".into(),
                request: cases[i].request(),
            });
        } else {
            events.push(Event::Finish {
                id,
                outcome: cases[i].outcome(),
            });
        }
    }
    // An omitted uncertain operation can equivalently run after every
    // observation, since our reference only has unconditional writes.
    let expected = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ]
    .iter()
    .any(|order| valid(&cases, times, order));
    let history = History {
        format: Format::UnversionedEmptyV2,
        events,
    };
    let actual = match check(&history, DEFAULT_MAX_STATES).verdict {
        Verdict::Legal { witnesses } => {
            let w = &witnesses[0];
            let mut all = w.order.clone();
            all.extend(&w.omitted);
            all.sort();
            assert_eq!(all, [0, 1, 2]);
            assert!(w.omitted.iter().all(|id| cases[*id as usize].optional()));
            let order: Vec<_> = w.order.iter().map(|id| *id as usize).collect();
            assert!(valid(&cases, times, &order), "{w:?} {history:?}");
            true
        }
        Verdict::Violation { .. } => false,
        other => panic!("{other:?}: {history:?}"),
    };
    assert_eq!(actual, expected, "{history:?}");
}

#[test]
fn exhaustive_three_attempt_reference() {
    let mut checked = 0;
    // Pair six distinct event positions into three invoke/finish intervals.
    // Renumber each pair by invocation order to remove symmetric cases.
    for end0 in 1..6 {
        let start1 = if end0 == 1 { 2 } else { 1 };
        for end1 in start1 + 1..6 {
            if end1 == end0 {
                continue;
            }
            let mut rest = (1..6).filter(|t| ![end0, start1, end1].contains(t));
            let times = [
                0,
                start1,
                rest.next().unwrap(),
                end0,
                end1,
                rest.next().unwrap(),
            ];
            for a in CASES {
                for b in CASES {
                    for c in CASES {
                        compare([a, b, c], &times);
                        checked += 1;
                    }
                }
            }
        }
    }
    assert_eq!(checked, 15_000);
}
