// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

// Serde buffers internally tagged events while determining the variant.
// Keep a payload a single string during that step, not one token per byte.
mod body {
    use base64::{display::Base64Display, engine::general_purpose::STANDARD, Engine};
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&Base64Display::new(bytes, &STANDARD))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        STANDARD
            .decode(String::deserialize(deserializer)?)
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct History {
    pub format: Format,
    pub events: Vec<Event>,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum Format {
    #[serde(rename = "s3-unversioned-empty-v2")]
    UnversionedEmptyV2,
}

/// Positions in the supervisor's event stream establish real-time precedence.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case", deny_unknown_fields)]
pub enum Event {
    Invoke {
        id: u64,
        logical: u64,
        frontend: String,
        bucket: String,
        key: String,
        request: Request,
    },
    Finish {
        id: u64,
        outcome: Outcome,
    },
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "method", rename_all = "UPPERCASE", deny_unknown_fields)]
pub enum Request {
    Put {
        #[serde(with = "body")]
        body: Vec<u8>,
    },
    Get {},
    Head {},
    Delete {},
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Outcome {
    /// Complete response. The recorder decodes an S3 error body into error.
    Http {
        status: u16,
        #[serde(with = "body")]
        body: Vec<u8>,
        length: Option<u64>,
        etag: Option<String>,
        error: Option<String>,
    },
    Unsent {},
    Lost {},
    Truncated {},
    InvalidResponse {},
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Action<'a> {
    Put {
        body: &'a [u8],
        etag: Option<&'a str>,
    },
    Delete,
    Missing,
    Present {
        body: Option<&'a [u8]>,
        length: u64,
        etag: &'a str,
    },
    NoEffect,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Operation<'a> {
    pub id: u64,
    pub start: usize,
    pub request: &'a Request,
    // An uncertain mutation may still take effect after the client gives up.
    pub end: Option<usize>,
    pub action: Action<'a>,
}

impl Request {
    /// Check the complete HTTP response shape independently of object state.
    /// A recorder must also check which status its workload expected.
    pub fn accepts_http_response(&self, outcome: &Outcome) -> bool {
        matches!(outcome, Outcome::Http { .. }) && classify(self, outcome).is_ok()
    }
}

fn classify<'a>(request: &'a Request, outcome: &'a Outcome) -> Result<Action<'a>, &'static str> {
    use Action::*;
    let (status, body, length, etag, error) = match outcome {
        Outcome::Unsent {} => return Ok(NoEffect),
        Outcome::Truncated {} => return Err("truncated response"),
        Outcome::InvalidResponse {} => return Err("invalid response headers or error XML"),
        Outcome::Lost {} => {
            return match request {
                Request::Put { body } => Ok(Put { body, etag: None }),
                Request::Delete {} => Ok(Delete),
                _ => Err("lost read response"),
            }
        }
        Outcome::Http {
            status,
            body,
            length,
            etag,
            error,
        } => (
            *status,
            body.as_slice(),
            *length,
            etag.as_deref(),
            error.as_deref(),
        ),
    };

    if etag.is_some_and(str::is_empty) {
        return Err("empty ETag");
    }
    match (request, status, error, etag) {
        (Request::Put { body: value }, 200, None, Some(tag))
            if body.is_empty() && length.unwrap_or(0) == 0 =>
        {
            Ok(Put {
                body: value,
                etag: Some(tag),
            })
        }
        (Request::Delete {}, 204, None, None) if body.is_empty() && length.unwrap_or(0) == 0 => {
            Ok(Delete)
        }
        (Request::Get {}, 404, Some("NoSuchKey"), None) | (Request::Head {}, 404, None, None)
            if body.is_empty() =>
        {
            Ok(Missing)
        }
        (Request::Get {}, 200, None, Some(tag)) if length == Some(body.len() as u64) => {
            Ok(Present {
                body: Some(body),
                length: body.len() as u64,
                etag: tag,
            })
        }
        (Request::Head {}, 200, None, Some(tag)) if body.is_empty() => Ok(Present {
            body: None,
            length: length.ok_or("HEAD missing length")?,
            etag: tag,
        }),
        _ => Err("unexpected HTTP status, error, ETag, length or body"),
    }
}

type Groups<'a> = BTreeMap<(&'a str, &'a str), Vec<Operation<'a>>>;

// Validate the entire trace before accepting any per-key result.
pub(super) fn partition(history: &History) -> Result<Groups<'_>, String> {
    if history.events.is_empty() {
        return Err("empty history".into());
    }
    let mut attempts = BTreeMap::new();
    let mut logical_requests = BTreeMap::new();
    let mut groups = Groups::new();
    for (index, event) in history.events.iter().enumerate() {
        let position = index + 1;
        match event {
            Event::Invoke {
                id,
                logical,
                frontend,
                bucket,
                key,
                request,
            } => {
                if frontend.is_empty() || bucket.is_empty() || key.is_empty() {
                    return Err(format!("attempt {id}: missing frontend, bucket or key"));
                }
                let object = (bucket.as_str(), key.as_str());
                let input = (object, request);
                if logical_requests
                    .insert(*logical, input)
                    .is_some_and(|old| old != input)
                {
                    return Err(format!(
                        "attempt {id}: retry changed logical request {logical}"
                    ));
                }
                if attempts.insert(*id, Some((position, input))).is_some() {
                    return Err(format!("duplicate invocation {id}"));
                }
            }
            Event::Finish { id, outcome } => {
                let (start, (object, request)) = attempts
                    .get_mut(id)
                    .and_then(Option::take)
                    .ok_or_else(|| format!("attempt {id}: finish without open invocation"))?;
                let action =
                    classify(request, outcome).map_err(|e| format!("attempt {id}: {e}"))?;
                groups.entry(object).or_default().push(Operation {
                    id: *id,
                    start,
                    request,
                    end: (!matches!(outcome, Outcome::Lost {})).then_some(position),
                    action,
                });
            }
        }
    }
    if let Some((id, _)) = attempts.iter().find(|(_, open)| open.is_some()) {
        return Err(format!("attempt {id}: missing finish"));
    }
    // Try definite observations before speculating about lost writes. Keep
    // response order within each group for the search's deadline calculation.
    for ops in groups.values_mut() {
        ops.sort_by_key(|op| op.end.is_none());
    }
    Ok(groups)
}
