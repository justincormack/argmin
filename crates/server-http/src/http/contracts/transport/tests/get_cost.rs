// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Run with cargo test --release -p server-http --lib get_transport_cost -- --ignored --nocapture.
//! The controls deliberately relax GET lifetime guarantees for measurement only.

use super::*;
use crate::http::{
    contracts::prime, s3_response_to_hyper, HttpFrontend, HttpRequestAdmission,
    ResponseFailureDiagnostics, S3HyperBody, S3HyperBodyState, S3Request, TransportSecurity,
};
use hyper_util::rt::TokioIo;
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

const CHUNK: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Plain,
    Observe,
    Production,
}

impl Mode {
    fn attach(self, body: &mut S3HyperBody, slot: Option<&ResponseSlot>) {
        let signal = body.commit_signal.as_ref().expect("primed GET");
        if self != Self::Production {
            // Both controls resume on Hyper's next body poll, using the
            // existing worker channel and the same primed prefix.
            let S3HyperBodyState::Streaming(stream) = &mut body.state else {
                panic!("expected a streaming GET");
            };
            stream.resume_worker_after_first_frame = signal.resume.lock().unwrap().take();
            assert!(stream.resume_worker_after_first_frame.is_some());
        }
        if let Some(slot) = slot {
            slot.attach_response(body);
        }
    }
}

struct Fixture {
    frontend: Arc<HttpFrontend>,
    request: String,
    epoch: u64,
    payload: Vec<u8>,
}

struct Sample {
    client: Duration,
    admission: Duration,
}

impl Fixture {
    fn new(dir: &std::path::Path, size: usize) -> Self {
        let frontend = Arc::new(crate::http::tests::setup_frontend(dir));
        let payload = vec![42; size];
        let signed = crate::http::tests::setup_scoped_worker_object(&frontend, &payload);
        let mut request = format!("GET {} HTTP/1.1\r\n", signed.uri);
        for (name, value) in &signed.headers {
            request.push_str(&format!("{name}: {}\r\n", value.to_str().unwrap()));
        }
        request.push_str("Connection: close\r\n\r\n");
        Self {
            frontend,
            request,
            epoch: signed.request_epoch_seconds,
            payload,
        }
    }

    async fn get(&self, mode: Mode, cancel: bool) -> (Sample, Vec<u8>) {
        // Even if Hyper writes as fast as possible, it cannot finish the large
        // response before the cancelling client stops reading.
        let (mut client, server) = tokio::io::duplex(16 * 1024);
        let capacity = Arc::new(Semaphore::new(1));
        let start = Instant::now();
        let admission = Mutex::new(Some(HttpRequestAdmission::new(
            Arc::clone(&capacity).try_acquire_owned().unwrap(),
        )));
        let registry = (mode != Mode::Plain).then(|| Arc::new(CommitRegistry::default()));
        let slot = registry.as_ref().map(|r| r.begin_request(false));
        let service =
            hyper::service::service_fn(|request: http::Request<hyper::body::Incoming>| {
                let slot = slot.as_deref();
                let admission = admission.lock().unwrap().take().unwrap();
                let frontend = Arc::clone(&self.frontend);
                let request = S3Request::from_hyper_headers(
                    request.into_parts().0,
                    TransportSecurity::InsecureHttp,
                    self.epoch,
                )
                .unwrap()
                .with_http_admission(admission.clone());
                async move {
                    let response = tokio::task::spawn_blocking(move || {
                        prime(frontend.handle_s3_request(request), CHUNK)
                    })
                    .await
                    .unwrap();
                    let mut response = s3_response_to_hyper(
                        response,
                        Some(admission),
                        CHUNK,
                        ResponseFailureDiagnostics::new(false, false),
                    );
                    assert_eq!(response.status(), 200);
                    let body = response.body_mut();
                    mode.attach(body, slot);
                    Ok::<_, std::convert::Infallible>(response)
                }
            });
        let serve = async {
            let builder = hyper::server::conn::http1::Builder::new();
            if let Some(registry) = &registry {
                let io = TrackedIo::new(server, Arc::clone(registry));
                builder.serve_connection(TokioIo::new(io), service).await
            } else {
                builder
                    .serve_connection(TokioIo::new(server), service)
                    .await
            }
        };
        let capacity = &capacity;
        let receive = async move {
            client.write_all(self.request.as_bytes()).await.unwrap();
            let mut wire = Vec::new();
            if cancel {
                wire.resize(4096, 0);
                client.read_exact(&mut wire).await.unwrap();
                assert_eq!(capacity.available_permits(), 0);
            } else {
                client.read_to_end(&mut wire).await.unwrap();
            }
            drop(client);
            (start.elapsed(), wire)
        };
        let released = async {
            let _permit = capacity.acquire().await.unwrap();
            start.elapsed()
        };
        let (result, (client, wire), admission) = tokio::join!(serve, receive, released);
        assert_eq!(result.is_err(), cancel, "{result:?}");
        assert!(wire.starts_with(b"HTTP/1.1 200 OK\r\n"));
        let offset = wire.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        let payload = &wire[offset..];
        assert!(!payload.is_empty());
        assert_eq!(payload.len() < self.payload.len(), cancel);
        assert_eq!(payload, &self.payload[..payload.len()]);
        if cancel {
            assert!(admission >= client);
        }
        if let Some(slot) = slot {
            let state = slot.state.lock().unwrap();
            assert!(state.committed);
            match state.termination {
                Some(Termination::Completed) => assert!(!cancel && state.payload_flushed),
                Some(Termination::Cancelled) => assert!(cancel),
                None => panic!("missing transport outcome"),
            }
        }
        (Sample { client, admission }, wire)
    }
}

// Replay a captured success on a reused registry to separate framing and
// slot bookkeeping from storage, worker scheduling and transport I/O.
fn measure_framing(wire: &[u8]) {
    const REPLAYS: u32 = 50_000;
    let registry = CommitRegistry::default();
    let start = Instant::now();
    for _ in 0..REPLAYS {
        let slot = registry.begin_request(false);
        slot.attach(None);
        for bytes in std::hint::black_box(wire).chunks(16 * 1024) {
            registry.accepted(bytes);
            registry.flushed();
        }
        std::hint::black_box(slot);
    }
    let elapsed = start.elapsed() / REPLAYS;
    println!("wire_bytes={} framing={elapsed:?}/response", wire.len());
}

#[derive(Default)]
struct Results {
    samples: Vec<Sample>,
    elapsed: Duration,
}

impl Results {
    fn report(&self, mode: Mode, cancel: bool) {
        let percentiles = |metric: fn(&Sample) -> Duration| {
            let mut values: Vec<_> = self.samples.iter().map(metric).collect();
            values.sort_unstable();
            [50, 95].map(|p| values[(values.len() * p).div_ceil(100) - 1].as_secs_f64() * 1e6)
        };
        let rate = self.samples.len() as f64 / self.elapsed.as_secs_f64();
        println!(
            "{mode:?} {rate:.0} requests/s client_us={:.1?} admission_us={:.1?}",
            percentiles(|s| s.client),
            percentiles(|s| s.admission)
        );
        if cancel {
            println!(
                "  cancel_to_release_us={:.1?}",
                percentiles(|s| s.admission - s.client)
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "comparative GET transport benchmark"]
async fn get_transport_cost() {
    let modes = [Mode::Plain, Mode::Observe, Mode::Production];
    for size in [4096, 4 * CHUNK] {
        let tmp = test_util::tempdir();
        let fixture = Arc::new(Fixture::new(tmp.path(), size));
        let (_, wire) = fixture.get(Mode::Production, false).await;
        measure_framing(&wire);
        for (concurrency, cancel) in [(1, false), (8, false), (8, true)] {
            if cancel && size <= CHUNK {
                continue;
            }
            println!("bytes={size} concurrency={concurrency} cancel={cancel} p50,p95");
            let mut results = modes.map(|_| Results::default());
            // Warm up all modes, then rotate their order within each round.
            for round in 0..=12 {
                for i in 0..modes.len() {
                    let index = (round + i) % modes.len();
                    let mode = modes[index];
                    let mut tasks = tokio::task::JoinSet::new();
                    let start = Instant::now();
                    for _ in 0..concurrency {
                        let fixture = Arc::clone(&fixture);
                        tasks.spawn(async move {
                            let mut samples = Vec::new();
                            for _ in 0..64 {
                                samples.push(fixture.get(mode, cancel).await.0);
                            }
                            samples
                        });
                    }
                    while let Some(result) = tasks.join_next().await {
                        let samples = result.unwrap();
                        if round > 0 {
                            results[index].samples.extend(samples);
                        }
                    }
                    if round > 0 {
                        results[index].elapsed += start.elapsed();
                    }
                }
            }
            for (mode, result) in modes.into_iter().zip(results) {
                result.report(mode, cancel);
            }
        }
    }
}
