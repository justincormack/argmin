// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;

use crate::trace::{Action, Operation};
use crate::{BlockedRead, Request, MAX_ATTEMPTS_PER_KEY};

pub(super) enum KeyVerdict {
    Legal {
        order: Vec<u64>,
        omitted: Vec<u64>,
    },
    Violation {
        failing_prefix: usize,
        blocked: BlockedRead,
    },
}

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
struct Value<'a> {
    // Index into the immutable operations, so the memo key need not hash bodies.
    writer: usize,
    etag: Option<&'a str>,
}

fn apply<'a>(
    ops: &[Operation<'a>],
    index: usize,
    current: Option<Value<'a>>,
) -> Result<Option<Value<'a>>, &'static str> {
    match ops[index].action {
        Action::NoEffect => Ok(current),
        Action::Put { etag, .. } => Ok(Some(Value {
            writer: index,
            etag,
        })),
        Action::Delete => Ok(None),
        Action::Missing if current.is_none() => Ok(None),
        Action::Missing => Err("observed absence while present"),
        Action::Present { body, length, etag } => {
            let mut value = current.ok_or("observed value while absent")?;
            let Action::Put { body: written, .. } = ops[value.writer].action else {
                unreachable!("only a PUT creates a value");
            };
            if written.len() as u64 != length {
                return Err("length differs");
            }
            if body.is_some_and(|bytes| bytes != written) {
                return Err("bytes differ");
            }
            if value.etag.is_some_and(|tag| tag != etag) {
                return Err("ETag differs");
            }
            // A lost PUT reply leaves its ETag unknown until the first read.
            value.etag = Some(etag);
            Ok(Some(value))
        }
    }
}

struct Search<'a, 's> {
    ops: &'s [Operation<'a>],
    required: u64,
    seen: HashSet<(u64, Option<Value<'a>>)>,
    order: Vec<u64>,
    blocked: Option<(usize, BlockedRead)>,
    budget: usize,
}

impl<'a> Search<'a, '_> {
    fn visit(&mut self, remaining: u64, value: Option<Value<'a>>) -> Result<bool, ()> {
        let required = remaining & self.required;
        if required == 0 {
            return Ok(true);
        }
        if !self.seen.insert((remaining, value)) {
            return Ok(false);
        }
        if self.seen.len() > self.budget {
            return Err(());
        }

        // Required operations are in finish order. All predecessors of a candidate
        // have run iff it started before the earliest outstanding response.
        // Lost replies never set this deadline. Leave them unchosen to omit.
        let deadline = self.ops[required.trailing_zeros() as usize].end.unwrap();
        let mut candidates = remaining;
        while candidates != 0 {
            let index = candidates.trailing_zeros() as usize;
            candidates &= candidates - 1;
            let op = self.ops[index];
            if op.start >= deadline {
                continue;
            }
            match apply(self.ops, index, value) {
                Ok(next) => {
                    self.order.push(op.id);
                    if self.visit(remaining ^ (1 << index), next)? {
                        return Ok(true);
                    }
                    self.order.pop();
                }
                Err(mismatch) => {
                    // Prefer an explanation after the longest matched order.
                    let depth = self.order.len();
                    if self.blocked.is_some_and(|(best, _)| best >= depth) {
                        continue;
                    }
                    self.blocked = Some((
                        depth,
                        BlockedRead {
                            attempt: op.id,
                            last_put: value.map(|v| self.ops[v.writer].id),
                            mismatch,
                        },
                    ));
                }
            }
        }
        Ok(false)
    }
}

fn solve(ops: &[Operation<'_>], states: &mut usize, max: usize) -> Result<KeyVerdict, ()> {
    let mut required = 0;
    for (i, op) in ops.iter().enumerate() {
        if op.end.is_some() {
            required |= 1 << i;
        }
    }
    let mut search = Search {
        ops,
        required,
        seen: HashSet::new(),
        order: Vec::new(),
        blocked: None,
        budget: max - *states,
    };
    let remaining = u64::MAX >> (MAX_ATTEMPTS_PER_KEY - ops.len());
    let result = search.visit(remaining, None);
    *states += search.seen.len().min(search.budget);
    if result? {
        let omitted = ops
            .iter()
            .filter(|op| !search.order.contains(&op.id))
            .map(|op| op.id)
            .collect();
        Ok(KeyVerdict::Legal {
            order: search.order,
            omitted,
        })
    } else {
        let (_, blocked) = search
            .blocked
            .expect("only an inconsistent read can block a history");
        Ok(KeyVerdict::Violation {
            failing_prefix: ops.iter().filter_map(|op| op.end).max().unwrap(),
            blocked,
        })
    }
}

// A shorter history cannot use information from later responses, including
// ETags and proof of non-dispatch. A pending read can always be omitted.
fn prefix<'a>(ops: &[Operation<'a>], cut: usize) -> Vec<Operation<'a>> {
    ops.iter()
        .copied()
        .filter_map(|mut op| {
            if op.start > cut {
                return None;
            }
            if op.end.is_some_and(|end| end > cut) {
                op.end = None;
                op.action = match op.request {
                    Request::Put { body } => Action::Put { body, etag: None },
                    Request::Delete {} => Action::Delete,
                    _ => return None,
                };
            }
            Some(op)
        })
        .collect()
}

pub(super) fn check_key(
    ops: &[Operation<'_>],
    states: &mut usize,
    max: usize,
) -> Result<KeyVerdict, String> {
    if ops.len() > MAX_ATTEMPTS_PER_KEY {
        return Err(format!(
            "{} attempts exceed per-key limit {MAX_ATTEMPTS_PER_KEY}",
            ops.len()
        ));
    }
    let mut result = solve(ops, states, max).map_err(|_| "state budget exhausted")?;
    if matches!(result, KeyVerdict::Violation { .. }) {
        // Find the earliest contradictory completion. If diagnosis runs out
        // of budget, keep the shortest prefix already proven impossible.
        let ends: Vec<_> = ops.iter().filter_map(|op| op.end).collect();
        let mut low = 0;
        let mut high = ends.len() - 1;
        while low < high {
            let mid = low + (high - low) / 2;
            match solve(&prefix(ops, ends[mid]), states, max) {
                Ok(KeyVerdict::Legal { .. }) => low = mid + 1,
                Ok(violation) => {
                    result = violation;
                    high = mid;
                }
                Err(()) => break,
            }
        }
    }
    Ok(result)
}
