// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hyper::body::{Body, Frame, SizeHint};
use hyper_util::rt::TokioIo;
use tokio::sync::oneshot;

mod conversion;
mod detached;
mod request_worker;

struct BodyDropProbe {
    inner: Option<crate::http::S3HyperBody>,
    dropped: Option<oneshot::Sender<()>>,
}

impl Body for BodyDropProbe {
    type Data = bytes::Bytes;
    type Error = <crate::http::S3HyperBody as Body>::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Pin::new(self.get_mut().inner.as_mut().unwrap()).poll_frame(cx)
    }
    fn is_end_stream(&self) -> bool {
        self.inner.as_ref().unwrap().is_end_stream()
    }
    fn size_hint(&self) -> SizeHint {
        self.inner.as_ref().unwrap().size_hint()
    }
}

impl Drop for BodyDropProbe {
    fn drop(&mut self) {
        drop(self.inner.take());
        if let Some(dropped) = self.dropped.take() {
            let _ = dropped.send(());
        }
    }
}

struct FlushGateState {
    accepted: Vec<u8>,
    allowed: bool,
    blocked: Option<oneshot::Sender<()>>,
    waiter: Option<std::task::Waker>,
}

struct FlushGateIo {
    request: bytes::Bytes,
    state: Arc<Mutex<FlushGateState>>,
}

impl AsyncRead for FlushGateIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.request.is_empty() {
            return Poll::Pending;
        }
        let count = self.request.len().min(buf.remaining());
        buf.put_slice(&self.request[..count]);
        self.request = self.request.slice(count..);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for FlushGateIo {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut state = self.state.lock().unwrap();
        assert!(
            state.accepted.len() + bytes.len() <= 16 * 1024,
            "bounded error-document fixture"
        );
        state.accepted.extend_from_slice(bytes);
        Poll::Ready(Ok(bytes.len()))
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let blocked = {
            let mut state = self.state.lock().unwrap();
            // Permit early header-only flushes. Block precisely after Hyper's
            // actual complete chunked document, not after a synthetic tuple.
            if state.allowed || !state.accepted.ends_with(b"\r\n0\r\n\r\n") {
                return Poll::Ready(Ok(()));
            }
            state.waiter = Some(cx.waker().clone());
            state.blocked.take()
        };
        if let Some(blocked) = blocked {
            let _ = blocked.send(());
        }
        Poll::Pending
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
    }
}

async fn source_and_admission_outlive_hyper_body(cancel: bool) {
    let before = observability::metrics_snapshot().inflight_requests;
    let tmp = test_util::tempdir();
    let host = if cancel {
        "lifetime-cancelled"
    } else {
        "lifetime-flushed"
    };
    let mut frontend = crate::http::tests::setup_frontend(tmp.path());
    frontend.host_id = Arc::from(host);
    let frontend = Arc::new(frontend);
    let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
    let registry = Arc::new(CommitRegistry::default());
    let (observed_tx, observed_rx) = mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(host, move |observation| {
        let _ = observed_tx.send(observation);
    });
    let (dropped_tx, mut dropped_rx) = oneshot::channel();
    let dropped_tx = Arc::new(Mutex::new(Some(dropped_tx)));
    let (blocked_tx, mut blocked_rx) = oneshot::channel();
    let state = Arc::new(Mutex::new(FlushGateState {
        accepted: Vec::with_capacity(16 * 1024),
        allowed: false,
        blocked: Some(blocked_tx),
        waiter: None,
    }));
    let io = FlushGateIo {
        request: bytes::Bytes::from_static(
            b"GET /missing/key HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        ),
        state: Arc::clone(&state),
    };
    let io = TokioIo::new(TrackedIo::new(io, Arc::clone(&registry)));
    let service = {
        let semaphore = Arc::clone(&semaphore);
        hyper::service::service_fn(move |request: http::Request<hyper::body::Incoming>| {
            let frontend = Arc::clone(&frontend);
            let semaphore = Arc::clone(&semaphore);
            let registry = Arc::clone(&registry);
            let dropped_tx = Arc::clone(&dropped_tx);
            async move {
                let slot = registry.begin_request(request.method() == http::Method::HEAD);
                let admission = crate::http::HttpRequestAdmission::new(
                    semaphore.acquire_owned().await.unwrap(),
                );
                let (parts, body) = request.into_parts();
                let bytes = http_body_util::BodyExt::collect(body)
                    .await
                    .unwrap()
                    .to_bytes();
                let request = crate::http::S3Request::from_hyper(
                    parts,
                    bytes,
                    crate::http::TransportSecurity::InsecureHttp,
                    0,
                )
                .unwrap()
                .with_http_admission(admission.clone());
                let trace = crate::http::new_request_trace_context();
                let ids = crate::http::WireResponseIds::new(trace.request_id(), host);
                let response = frontend.handle_s3_request(&request, &ids);
                let response = crate::http::s3_response_to_hyper(
                    response,
                    Some(admission),
                    8192,
                    crate::http::ResponseFailureDiagnostics::new(false, false),
                    crate::http::ResponseTraceMeta::new(
                        trace,
                        Arc::from(host),
                        "GET",
                        "/missing/key",
                        "",
                    ),
                );
                slot.attach_response(response.body());
                let dropped = dropped_tx.lock().unwrap().take();
                Ok::<_, std::convert::Infallible>(response.map(|body| BodyDropProbe {
                    inner: Some(body),
                    dropped,
                }))
            }
        })
    };
    let mut connection = tokio::spawn(async move {
        hyper::server::conn::http1::Builder::new()
            .serve_connection(io, service)
            .await
    });
    tokio::select! {
        result = &mut dropped_rx => result.expect("body drop notification"),
        result = &mut connection => panic!("connection finished before the body/flush barrier: {result:?}"),
    }
    tokio::select! {
        result = &mut blocked_rx => result.expect("final framing flush barrier"),
        result = &mut connection => panic!("connection finished before the flush barrier: {result:?}"),
    }
    let observation = observed_rx
        .try_recv()
        .expect("real dispatcher mapping before handoff");
    assert_eq!(observation.profile, "Get { conditional: false }");
    assert_eq!(observation.identity, "Xml(BucketNotFound)");
    assert_eq!(observation.channel, "OrdinaryXml");
    assert!(
        observation.source.strong_count() > 0,
        "transport, not a body/read worker, must retain the original error"
    );
    assert_eq!(semaphore.available_permits(), 0);
    assert_eq!(
        observability::metrics_snapshot().inflight_requests,
        before + 1
    );
    let raw = String::from_utf8(state.lock().unwrap().accepted.clone()).unwrap();
    assert!(raw.starts_with("HTTP/1.1 404 Not Found\r\n"));
    assert!(raw.contains("<Code>NoSuchBucket</Code>"));
    assert!(raw.contains("</Error>\r\n0\r\n\r\n"));
    if cancel {
        connection.abort();
        assert!(connection.await.unwrap_err().is_cancelled());
    } else {
        let waiter = {
            let mut state = state.lock().unwrap();
            state.allowed = true;
            state.waiter.take()
        };
        waiter.expect("registered final-flush waker").wake();
        connection.await.unwrap().unwrap();
    }
    assert_eq!(observation.source.strong_count(), 0);
    assert_eq!(semaphore.available_permits(), 1);
    assert_eq!(observability::metrics_snapshot().inflight_requests, before);
}

#[tokio::test(flavor = "multi_thread")]
async fn real_dispatch_error_source_and_admission_survive_last_frame_until_flush() {
    source_and_admission_outlive_hyper_body(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn real_dispatch_error_source_and_admission_survive_last_frame_until_transport_cancel() {
    source_and_admission_outlive_hyper_body(true).await;
}
