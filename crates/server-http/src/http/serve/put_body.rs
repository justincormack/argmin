// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! A streaming PUT owns both its verifier and the payload it will publish.
//! Only finish can take the buffer or session out of this module.

use super::*;
use crate::http::contracts::{self, Failure, PreparedStream, Stream, StreamingBody, VerifiedBody};

pub(super) struct Receiving {
    body: StreamingBody,
    buf: PooledSegmentBuffer,
    session_id: Option<SessionId>,
    segment_index: u32,
}

pub(super) enum Completed {
    Single(Ready<PooledSegmentBuffer>),
    Promoted(Ready<SessionId>),
}

pub(in crate::http) struct Ready<T> {
    verified: VerifiedBody<Stream>,
    payload: T,
}

impl<T> Ready<T> {
    pub(in crate::http) fn stream(&self) -> &Stream {
        self.verified.body()
    }

    pub(in crate::http) fn metadata(&self) -> &crate::http::SystemMetadata {
        self.verified.metadata()
    }

    pub(in crate::http) fn payload(&self) -> &T {
        &self.payload
    }
}

impl Ready<PooledSegmentBuffer> {
    pub(super) fn commit(self, frontend: &HttpFrontend) -> Result<DispatchedResponse, Failure> {
        let ctx = Arc::clone(&self.stream().ctx);
        contracts::execute_put(&ctx, || frontend.put_single_segment_object(self))
    }
}

impl Ready<SessionId> {
    pub(super) fn commit(self, frontend: &HttpFrontend) -> Result<DispatchedResponse, Failure> {
        let ctx = Arc::clone(&self.stream().ctx);
        contracts::execute_put(&ctx, || frontend.finalize_streaming_put(self))
    }
}

impl Receiving {
    pub(super) fn new(prepared: PreparedStream, state: &Arc<ServerState>) -> Self {
        Self {
            body: prepared.begin(),
            buf: PooledSegmentBuffer::new(state),
            session_id: None,
            segment_index: 0,
        }
    }
    pub(super) fn size(&self) -> u64 {
        self.body.size()
    }
    pub(super) fn session(&self) -> Option<&SessionId> {
        self.session_id.as_ref()
    }
    pub(super) fn buffered(&self) -> usize {
        self.buf.len()
    }
    pub(super) fn segment_index(&self) -> u32 {
        self.segment_index
    }

    pub(super) async fn ingest(
        &mut self,
        state: &Arc<ServerState>,
        payload: &[u8],
        timing: &mut StreamingBodyTiming,
        abort_guard: &Arc<StreamingAbortGuard>,
    ) -> Result<(), Box<DispatchedResponse>> {
        if payload.is_empty() {
            return Ok(());
        }
        let accounting_start = Instant::now();
        let first = self.size() == 0;
        self.body.update(payload);
        let ctx = self.body.context();
        let error_response = |err| contracts::body_error(ctx, err);
        if self.size() > MAX_OBJECT_SIZE {
            abort_streaming(state, ctx, self.session_id.clone()).await;
            return Err(Box::new(error_response(ServerError::ObjectTooLarge {
                size: self.size(),
                max: MAX_OBJECT_SIZE,
            })));
        }
        if first {
            emit_streaming_put_event(
                ctx,
                "streaming_put_body_started",
                format_args!(
                    "bucket={:?} key={:?} session_id={:?} frame_bytes={} body_bytes_received={}",
                    ctx.bucket(),
                    ctx.key(),
                    streaming_put_session_label(self.session_id.as_ref()),
                    payload.len(),
                    self.size()
                ),
            );
        }
        timing.ingest_local_us += elapsed_micros(accounting_start);

        let mut remaining = payload;
        let total = self.size();
        while !remaining.is_empty() {
            if self.buf.len() == crate::coordinator::INTERNAL_SEGMENT_SIZE {
                let mut flush_data = PooledSegmentBuffer::new(state);
                std::mem::swap(&mut self.buf, &mut flush_data);
                let mut append_state = StreamingPutAppendState {
                    session_id: &mut self.session_id,
                    segment_index: &mut self.segment_index,
                    timing,
                    abort_guard,
                };
                append_streaming_put_buffer(state, ctx, &mut append_state, flush_data, total)
                    .await?;
            }

            let fill_start = Instant::now();
            let needed = crate::coordinator::INTERNAL_SEGMENT_SIZE - self.buf.len();
            let take = needed.min(remaining.len());
            self.buf.extend_from_slice(&remaining[..take]);
            remaining = &remaining[take..];
            timing.ingest_local_us += elapsed_micros(fill_start);
        }

        Ok(())
    }

    pub(super) async fn finish(
        mut self,
        state: &Arc<ServerState>,
        trailers: &[(String, String)],
        timing: &mut StreamingBodyTiming,
        abort_guard: &Arc<StreamingAbortGuard>,
    ) -> Result<Completed, Box<DispatchedResponse>> {
        let ctx = Arc::clone(self.body.context());
        let total_size = self.size();
        let verified = match self.body.verify(trailers) {
            Ok(body) => body,
            Err(failure) => {
                abort_streaming(state, &ctx, self.session_id).await;
                return Err(Box::new(failure.render()));
            }
        };
        if self.session_id.is_none() {
            return Ok(Completed::Single(Ready {
                verified,
                payload: self.buf,
            }));
        }
        if !self.buf.is_empty() {
            emit_streaming_put_event(
                &ctx,
                "streaming_put_tail_segment_ready",
                format_args!(
                "bucket={:?} key={:?} session_id={:?} segment_index={} segment_bytes={} body_bytes_received={}",
                    ctx.bucket(),
                    ctx.key(),
                    streaming_put_session_label(self.session_id.as_ref()),
                    self.segment_index,
                    self.buf.len(),
                    total_size
                ),
            );
            let mut append = StreamingPutAppendState {
                session_id: &mut self.session_id,
                segment_index: &mut self.segment_index,
                timing,
                abort_guard,
            };
            append_streaming_put_buffer(state, &ctx, &mut append, self.buf, total_size).await?;
        }
        Ok(Completed::Promoted(Ready {
            verified,
            payload: self.session_id.expect("promoted session"),
        }))
    }
}

#[cfg(test)]
pub(in crate::http) fn single_for_test(
    prepared: PreparedStream,
    bytes: &[u8],
) -> Result<Ready<&[u8]>, ServerError> {
    let mut body = prepared.begin();
    body.update(bytes);
    let verified = body.verify(&[]).map_err(Failure::into_error)?;
    Ok(Ready {
        verified,
        payload: bytes,
    })
}

#[cfg(test)]
pub(super) fn promoted_for_test(
    prepared: PreparedStream,
    bytes: &[u8],
    session: SessionId,
) -> Result<Ready<SessionId>, ServerError> {
    let mut body = prepared.begin();
    body.update(bytes);
    let verified = body.verify(&[]).map_err(Failure::into_error)?;
    Ok(Ready {
        verified,
        payload: session,
    })
}
