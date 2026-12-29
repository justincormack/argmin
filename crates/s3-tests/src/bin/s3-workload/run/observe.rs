// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Fresh reads after a workload. The collector derives expectations separately.
use super::{read_body, Client, Instant, Manifest, RequestId, Result, Serialize, MARKER, TIMEOUT};
use crate::failure;
use tokio::time::timeout;

#[derive(Serialize)]
pub struct Observation {
    index: usize,
    request_id: Option<String>,
    #[serde(flatten)]
    state: State,
}

#[derive(Serialize)]
#[serde(tag = "state", rename_all = "lowercase")]
enum State {
    Live {
        marker: Option<String>,
        verified_bytes: usize,
    },
    Absent,
    Failed {
        error: String,
    },
}

async fn get(c: &Client, m: &Manifest, index: usize, id: &mut Option<String>) -> Result<State> {
    let start = Instant::now();
    let response = c
        .get_object()
        .bucket(&m.dataset.bucket)
        .key(m.key(index))
        .send()
        .await;
    *id = response.request_id().map(str::to_owned);
    match response {
        Err(e)
            if e.raw_response().is_some_and(|r| r.status().as_u16() == 404)
                && e.as_service_error().is_some_and(|s| s.is_no_such_key()) =>
        {
            Ok(State::Absent)
        }
        Err(e) => Err(failure(e)),
        Ok(response) => {
            let marker = response.metadata().and_then(|v| v.get(MARKER)).cloned();
            let verified = read_body(
                response,
                m.dataset.object_bytes,
                Some(m.payload(index)),
                start,
            )
            .await?;
            Ok(State::Live {
                marker,
                verified_bytes: verified.bytes,
            })
        }
    }
}

pub async fn observe(
    c: &Client,
    m: &Manifest,
    indexes: Vec<usize>,
    mut emit: impl FnMut(Observation) -> Result<()>,
) -> Result<()> {
    // Each of at most 256 workers retires on the first failed mutation.
    if !(1..=256).contains(&indexes.len())
        || indexes.iter().any(|&i| i >= m.dataset.objects)
        || indexes.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err("expected 1..256 sorted unique dataset indexes".into());
    }
    for index in indexes {
        let mut request_id = None;
        let state = match timeout(TIMEOUT, get(c, m, index, &mut request_id)).await {
            Ok(Ok(state)) => state,
            Ok(Err(error)) => State::Failed { error },
            Err(_) => State::Failed {
                error: "Timeout".into(),
            },
        };
        emit(Observation {
            index,
            request_id,
            state,
        })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::setup;
    use s3_tests::RT;

    #[test]
    fn reads_seeded_overwritten_absent_and_corrupt_slots() {
        RT.block_on(async {
            let (_server, m, c) = setup().await;
            m.populate(&c).await.unwrap();
            for index in [1, 3] {
                let mut payload = m.payload(index);
                if index == 3 { payload[0] ^= 1; }
                c.put_object().bucket(&m.dataset.bucket).key(m.key(index))
                    .metadata(MARKER, "generation").body(payload.into()).send().await.unwrap();
            }
            c.delete_object().bucket(&m.dataset.bucket).key(m.key(2)).send().await.unwrap();
            let mut reads = Vec::new();
            observe(&c, &m, vec![0, 1, 2, 3], |read| {
                reads.push(read);
                Ok(())
            }).await.unwrap();
            assert!(reads.iter().all(|r| r.request_id.is_some()));
            assert!(matches!(reads[0].state, State::Live { marker: None, verified_bytes: 259 }));
            assert!(matches!(&reads[1].state, State::Live { marker: Some(id), .. } if id == "generation"));
            assert!(matches!(reads[2].state, State::Absent));
            assert!(matches!(&reads[3].state, State::Failed { error } if error == "PayloadMismatch"));
            assert!(observe(&c, &m, vec![0,0], |_| Ok(())).await.is_err());
            assert!(observe(&c, &m, vec![m.dataset.objects], |_| Ok(())).await.is_err());
        });
    }
}
