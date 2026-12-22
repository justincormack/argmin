// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! HTTP/1 response commitment is observed at the plaintext transport writer,
//! below Hyper's header buffer (and above TLS when TLS is enabled). Polling a
//! body, returning a service response, or producing a first chunk is not proof
//! that headers have been committed. The framing parser copies no payload;
//! attached response lifetimes retain their own unread-body/resource owners.

use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::Contract;

pub(in crate::http) struct CommitSignal {
    pub(super) contract: Arc<Contract>,
    committed: AtomicBool,
    resume: Mutex<Option<mpsc::Sender<()>>>,
}

impl CommitSignal {
    pub(in crate::http) fn new(contract: Arc<Contract>, resume: mpsc::Sender<()>) -> Arc<Self> {
        Arc::new(Self {
            contract,
            committed: AtomicBool::new(false),
            resume: Mutex::new(Some(resume)),
        })
    }

    fn commit(&self) {
        self.committed.store(true, Ordering::Release);
    }

    fn resume(&self) {
        if let Some(resume) = self.resume.lock().unwrap_or_else(|p| p.into_inner()).take() {
            let _ = resume.send(());
        }
    }

    pub(in crate::http) fn committed(&self) -> bool {
        self.committed.load(Ordering::Acquire)
    }

    pub(in crate::http) fn cancel(&self) {
        self.resume.lock().unwrap_or_else(|p| p.into_inner()).take();
    }
}

#[derive(Clone, Copy)]
enum Termination {
    Completed,
    Cancelled,
}

#[derive(Default)]
struct ResponseSlotState {
    signal: Option<Arc<CommitSignal>>,
    lifetime: Option<Arc<crate::http::ResponseLifetime>>,
    attached: bool,
    committed: bool,
    payload_flushed: bool,
    termination: Option<Termination>,
}

struct TerminatedResponse {
    signal: Option<Arc<CommitSignal>>,
    lifetime: Option<Arc<crate::http::ResponseLifetime>>,
    committed: bool,
    termination: Termination,
}

impl TerminatedResponse {
    // Waking workers, tracing, and dropping request resources must happen
    // outside both the framing and response-slot locks.
    fn finish(self) {
        if let Some(signal) = self.signal.as_ref() {
            signal.cancel();
        }
        if let Some(lifetime) = self.lifetime.as_ref() {
            lifetime.transport_finished(
                self.committed,
                matches!(self.termination, Termination::Completed),
            );
        }
    }
}

pub(in crate::http) struct ResponseSlot {
    head: bool,
    state: Mutex<ResponseSlotState>,
}

impl ResponseSlot {
    pub(in crate::http) fn attach_response(&self, body: &crate::http::S3HyperBody) {
        // Actual request-method ownership, not body drop or an EOF inference.
        if self.head {
            body.lifetime.suppress_for_head();
        }
        self.attach_owner(body.commit_signal(), Some(Arc::clone(&body.lifetime)));
    }

    #[cfg(test)]
    fn attach(&self, signal: Option<Arc<CommitSignal>>) {
        self.attach_owner(signal, None);
    }

    fn attach_owner(
        &self,
        signal: Option<Arc<CommitSignal>>,
        lifetime: Option<Arc<crate::http::ResponseLifetime>>,
    ) {
        let (termination, committed, payload_flushed) = {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            assert!(!state.attached, "response already has a transport owner");
            state.attached = true;
            if state.termination.is_none() {
                state.signal = signal.clone();
                state.lifetime = lifetime.clone();
            }
            (state.termination, state.committed, state.payload_flushed)
        };
        if committed {
            if let Some(signal) = signal.as_ref() {
                signal.commit();
            }
        }
        if let Some(termination) = termination {
            TerminatedResponse {
                signal,
                lifetime,
                committed,
                termination,
            }
            .finish();
        } else if payload_flushed {
            if let Some(signal) = signal {
                signal.resume();
            }
        }
    }

    fn commit(&self) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.committed = true;
        if let Some(signal) = state.signal.as_ref() {
            signal.commit();
        }
    }

    fn payload_flushed(&self) {
        let signal = {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            state.payload_flushed = true;
            if state.termination.is_none() {
                state.signal.clone()
            } else {
                None
            }
        };
        if let Some(signal) = signal {
            signal.resume();
        }
    }

    fn terminate(&self, termination: Termination) {
        let response = {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if state.termination.is_some() {
                return;
            }
            state.termination = Some(termination);
            TerminatedResponse {
                signal: state.signal.take(),
                lifetime: state.lifetime.take(),
                committed: state.committed,
                termination,
            }
        };
        response.finish();
    }

    fn cancel(&self) {
        self.terminate(Termination::Cancelled);
    }

    fn closed(&self) {
        let complete = self
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .lifetime
            .as_ref()
            .is_some_and(|lifetime| lifetime.is_source_complete());
        self.terminate(if complete {
            Termination::Completed
        } else {
            Termination::Cancelled
        });
    }
}

// Observe Hyper's response framing continuously, including before a service
// response exists. A partially accepted 100 must survive attachment. Payload
// bytes are skipped, never searched for headers or copied into this parser.
#[derive(Default)]
pub(in crate::http) struct CommitRegistry(Mutex<Framing>);

impl CommitRegistry {
    fn has_service_response(&self) -> bool {
        let framing = self.0.lock().unwrap_or_else(|p| p.into_inner());
        framing.active.is_some() || !framing.responses.is_empty()
    }

    pub(in crate::http) fn begin_request(&self, head: bool) -> Arc<ResponseSlot> {
        let slot = Arc::new(ResponseSlot {
            head,
            state: Mutex::default(),
        });
        let poisoned = {
            let mut framing = self.0.lock().unwrap_or_else(|p| p.into_inner());
            if matches!(framing.phase, Phase::Poisoned) {
                true
            } else {
                framing.responses.push_back(Arc::clone(&slot));
                false
            }
        };
        if poisoned {
            slot.cancel();
        }
        slot
    }

    fn accepted(&self, bytes: &[u8]) {
        let cancelled = {
            let mut framing = self.0.lock().unwrap_or_else(|p| p.into_inner());
            framing.accepted(bytes);
            std::mem::take(&mut framing.cancelled)
        };
        for slot in cancelled {
            slot.cancel();
        }
    }

    fn flushed(&self) {
        let (prefixes, completed) = {
            let mut framing = self.0.lock().unwrap_or_else(|p| p.into_inner());
            (
                std::mem::take(&mut framing.awaiting_flush),
                std::mem::take(&mut framing.awaiting_completion),
            )
        };
        for slot in prefixes {
            slot.payload_flushed();
        }
        for slot in completed {
            slot.terminate(Termination::Completed);
        }
    }

    fn closed(&self) {
        self.flushed();
        let (until_close, cancelled) = {
            let mut framing = self.0.lock().unwrap_or_else(|p| p.into_inner());
            let until_close = if matches!(framing.phase, Phase::UntilClose) {
                framing.active.take().map(|active| active.slot)
            } else {
                None
            };
            framing.cancel();
            (until_close, std::mem::take(&mut framing.cancelled))
        };
        if let Some(slot) = until_close {
            slot.closed();
        }
        for slot in cancelled {
            slot.cancel();
        }
    }

    fn cancel(&self) {
        let cancelled = {
            let mut framing = self.0.lock().unwrap_or_else(|p| p.into_inner());
            framing.cancel();
            std::mem::take(&mut framing.cancelled)
        };
        for slot in cancelled {
            slot.cancel();
        }
    }
}

/// Add an S3 request ID to Hyper's own pre-dispatch 400 response. The
/// registry distinguishes it from an S3 response without parsing request
/// bytes or changing the response path owned by a service request.
pub(in crate::http) struct HyperIntakeIdIo<T> {
    inner: T,
    registry: Arc<CommitRegistry>,
    state: IntakeWriteState,
}

enum IntakeWriteState {
    Idle,
    Classifying(Vec<u8>),
    Pending { bytes: Vec<u8>, offset: usize },
}

impl<T> HyperIntakeIdIo<T> {
    pub(in crate::http) fn new(inner: T, registry: Arc<CommitRegistry>) -> Self {
        Self {
            inner,
            registry,
            state: IntakeWriteState::Idle,
        }
    }

    fn classify(&mut self, input: &[u8]) {
        const STATUS: &[u8] = b"HTTP/1.1 400";
        const MAX_HEADER: usize = 64 * 1024;
        let IntakeWriteState::Classifying(bytes) = &mut self.state else {
            unreachable!()
        };
        bytes.extend_from_slice(input);
        let is_prefix = STATUS.starts_with(bytes.as_slice());
        if !is_prefix && !bytes.starts_with(STATUS) {
            self.queue_classified(None);
            return;
        }
        if bytes.starts_with(STATUS) {
            if let Some(end) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
                self.queue_classified(Some(end));
            } else if bytes.len() > MAX_HEADER {
                self.queue_classified(None);
            }
        }
    }

    fn queue_classified(&mut self, header_end: Option<usize>) {
        let IntakeWriteState::Classifying(mut bytes) =
            std::mem::replace(&mut self.state, IntakeWriteState::Idle)
        else {
            unreachable!()
        };
        if let Some(end) = header_end {
            let has_id = bytes[..end].split(|byte| *byte == b'\n').any(|line| {
                line.get(..17)
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"x-amz-request-id:"))
            });
            if !has_id {
                let request_id = crate::http::new_request_trace_context()
                    .request_id()
                    .to_owned();
                let mut with_id = Vec::with_capacity(bytes.len() + request_id.len() + 20);
                with_id.extend_from_slice(&bytes[..end + 2]);
                with_id.extend_from_slice(b"x-amz-request-id: ");
                with_id.extend_from_slice(request_id.as_bytes());
                with_id.extend_from_slice(b"\r\n");
                with_id.extend_from_slice(&bytes[end + 2..]);
                bytes = with_id;
            }
        }
        self.state = IntakeWriteState::Pending { bytes, offset: 0 };
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for HyperIntakeIdIo<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> HyperIntakeIdIo<T> {
    fn drain_pending(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        loop {
            let IntakeWriteState::Pending { bytes, offset } = &mut self.state else {
                return Poll::Ready(Ok(()));
            };
            if *offset == bytes.len() {
                self.state = IntakeWriteState::Idle;
                continue;
            }
            match Pin::new(&mut self.inner).poll_write(cx, &bytes[*offset..]) {
                Poll::Ready(Ok(0)) => return Poll::Ready(Err(io::ErrorKind::WriteZero.into())),
                Poll::Ready(Ok(count)) => {
                    *offset += count;
                    if *offset == bytes.len() {
                        self.state = IntakeWriteState::Idle;
                    }
                }
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => return Poll::Pending,
            }
        }
    }

    fn prepare_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if matches!(self.state, IntakeWriteState::Classifying(_)) {
            self.queue_classified(None);
        }
        self.drain_pending(cx)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for HyperIntakeIdIo<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        input: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        match this.drain_pending(cx) {
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
            Poll::Pending => return Poll::Pending,
        }
        if !matches!(this.state, IntakeWriteState::Classifying(_)) {
            let status = b"HTTP/1.1 400";
            let possible_400 = status.starts_with(input) || input.starts_with(status);
            if !possible_400 || this.registry.has_service_response() {
                return Pin::new(&mut this.inner).poll_write(cx, input);
            }
            this.state = IntakeWriteState::Classifying(Vec::new());
        }
        this.classify(input);
        Poll::Ready(Ok(input.len()))
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let Some(first) = bufs.iter().find(|buf| !buf.is_empty()) else {
            return Poll::Ready(Ok(0));
        };
        let status = b"HTTP/1.1 400";
        let possible_400 = status.starts_with(first) || first.starts_with(status);
        if matches!(this.state, IntakeWriteState::Idle)
            && (!possible_400 || this.registry.has_service_response())
        {
            return Pin::new(&mut this.inner).poll_write_vectored(cx, bufs);
        }
        Pin::new(this).poll_write(cx, first)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        std::task::ready!(this.prepare_flush(cx))?;
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        std::task::ready!(this.prepare_flush(cx))?;
        Pin::new(&mut this.inner).poll_shutdown(cx)
    }
}

// Only retain a bounded prefix of a framing line, never payload bytes. Hyper
// emits the numeric Content-Length and "chunked" values we observe here; all
// other (possibly very long) header and trailer values are simply skipped.
struct Line {
    prefix: [u8; 128],
    len: usize,
    last: u8,
}

impl Default for Line {
    fn default() -> Self {
        Self {
            prefix: [0; 128],
            len: 0,
            last: 0,
        }
    }
}

impl Line {
    fn push(&mut self, byte: u8) -> bool {
        if byte == b'\n' && self.last == b'\r' {
            return true;
        }
        if self.len < self.prefix.len() {
            self.prefix[self.len] = byte;
        }
        self.len = (self.len + 1).min(self.prefix.len() + 1);
        self.last = byte;
        false
    }

    fn bytes(&self) -> &[u8] {
        let bytes = &self.prefix[..self.len.min(self.prefix.len())];
        if self.truncated() {
            bytes
        } else {
            bytes.strip_suffix(b"\r").unwrap_or(bytes)
        }
    }

    fn truncated(&self) -> bool {
        self.len > self.prefix.len()
    }
    fn empty(&self) -> bool {
        self.len == 1 && self.prefix[0] == b'\r'
    }
    fn reset(&mut self) {
        self.len = 0;
        self.last = 0;
    }
}

#[derive(Default)]
struct Headers {
    status: Option<u16>,
    length: Option<u64>,
    chunked: bool,
    transfer_encoded: bool,
}

impl Headers {
    fn line(&mut self, line: &Line) -> Result<bool, ()> {
        let bytes = line.bytes();
        if self.status.is_none() {
            if bytes.len() < 12 || !bytes.starts_with(b"HTTP/1.") || bytes[8] != b' ' {
                return Err(());
            }
            let status = std::str::from_utf8(&bytes[9..12])
                .map_err(|_| ())?
                .parse()
                .map_err(|_| ())?;
            self.status = Some(status);
        } else if line.empty() {
            return Ok(true);
        } else if let Some(colon) = bytes.iter().position(|byte| *byte == b':') {
            let (name, value) = (&bytes[..colon], &bytes[colon + 1..]);
            if name.eq_ignore_ascii_case(b"content-length") {
                if line.truncated() {
                    return Err(());
                }
                self.length = Some(
                    std::str::from_utf8(value)
                        .map_err(|_| ())?
                        .trim()
                        .parse()
                        .map_err(|_| ())?,
                );
            } else if name.eq_ignore_ascii_case(b"transfer-encoding") {
                if line.truncated() {
                    return Err(());
                }
                self.transfer_encoded = true;
                self.chunked = value
                    .rsplit(|byte| *byte == b',')
                    .next()
                    .is_some_and(|value| value.trim_ascii().eq_ignore_ascii_case(b"chunked"));
            }
        }
        Ok(false)
    }
}

enum Phase {
    Headers(Headers),
    Body(u64),
    ChunkSize,
    ChunkData(u64),
    ChunkEnd(u8),
    Trailers,
    UntilClose,
    Poisoned,
}

impl Default for Phase {
    fn default() -> Self {
        Self::Headers(Headers::default())
    }
}

struct ActiveResponse {
    slot: Arc<ResponseSlot>,
    resume_queued: bool,
}

#[derive(Default)]
struct Framing {
    responses: VecDeque<Arc<ResponseSlot>>,
    active: Option<ActiveResponse>,
    awaiting_flush: Vec<Arc<ResponseSlot>>,
    awaiting_completion: Vec<Arc<ResponseSlot>>,
    cancelled: Vec<Arc<ResponseSlot>>,
    phase: Phase,
    line: Line,
}

impl Framing {
    fn cancel(&mut self) {
        self.phase = Phase::Poisoned;
        self.cancelled.extend(self.responses.drain(..));
        if let Some(active) = self.active.take() {
            self.cancelled.push(active.slot);
        }
        self.cancelled.append(&mut self.awaiting_flush);
        self.cancelled.append(&mut self.awaiting_completion);
    }

    fn complete_active(&mut self) {
        if let Some(active) = self.active.take() {
            self.awaiting_completion.push(active.slot);
        }
    }

    fn accepted(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            match &mut self.phase {
                Phase::Body(left) | Phase::ChunkData(left) => {
                    let count = usize::try_from(*left)
                        .unwrap_or(usize::MAX)
                        .min(bytes.len());
                    *left -= count as u64;
                    bytes = &bytes[count..];
                    if count != 0 {
                        if let Some(active) =
                            self.active.as_mut().filter(|active| !active.resume_queued)
                        {
                            active.resume_queued = true;
                            self.awaiting_flush.push(Arc::clone(&active.slot));
                        }
                    }
                    if *left == 0 {
                        self.phase = if matches!(self.phase, Phase::Body(_)) {
                            self.complete_active();
                            Phase::default()
                        } else {
                            Phase::ChunkEnd(0)
                        };
                    }
                }
                Phase::Headers(headers) => {
                    let byte = bytes[0];
                    bytes = &bytes[1..];
                    if !self.line.push(byte) {
                        continue;
                    }
                    let done = match headers.line(&self.line) {
                        Ok(done) => done,
                        Err(()) => {
                            self.cancel();
                            return;
                        }
                    };
                    self.line.reset();
                    if !done {
                        continue;
                    }
                    let status = headers.status.unwrap_or(0);
                    if (100..200).contains(&status) {
                        self.phase = Phase::default();
                        continue;
                    }
                    let Some(slot) = self.responses.pop_front() else {
                        self.cancel();
                        return;
                    };
                    slot.commit();
                    let head = slot.head;
                    self.active = Some(ActiveResponse {
                        slot,
                        resume_queued: false,
                    });
                    self.phase = if head || status == 204 || status == 304 {
                        Phase::default()
                    } else if headers.chunked {
                        Phase::ChunkSize
                    } else if headers.transfer_encoded {
                        Phase::UntilClose
                    } else if let Some(length) = headers.length {
                        if length == 0 {
                            Phase::default()
                        } else {
                            Phase::Body(length)
                        }
                    } else {
                        Phase::UntilClose
                    };
                    if matches!(self.phase, Phase::Headers(_)) {
                        self.complete_active();
                    }
                }
                Phase::ChunkSize => {
                    let byte = bytes[0];
                    bytes = &bytes[1..];
                    if !self.line.push(byte) {
                        continue;
                    }
                    let size = self
                        .line
                        .bytes()
                        .split(|byte| *byte == b';')
                        .next()
                        .and_then(|value| std::str::from_utf8(value).ok())
                        .and_then(|value| u64::from_str_radix(value.trim(), 16).ok());
                    self.line.reset();
                    match size {
                        Some(0) => self.phase = Phase::Trailers,
                        Some(size) => self.phase = Phase::ChunkData(size),
                        None => {
                            self.cancel();
                            return;
                        }
                    }
                }
                Phase::ChunkEnd(matched) => {
                    let byte = bytes[0];
                    bytes = &bytes[1..];
                    if byte != b"\r\n"[usize::from(*matched)] {
                        self.cancel();
                        return;
                    }
                    *matched += 1;
                    if *matched == 2 {
                        self.phase = Phase::ChunkSize;
                    }
                }
                Phase::Trailers => {
                    let byte = bytes[0];
                    bytes = &bytes[1..];
                    if self.line.push(byte) {
                        let done = self.line.empty();
                        self.line.reset();
                        if done {
                            self.complete_active();
                            self.phase = Phase::default();
                        }
                    }
                }
                Phase::UntilClose => {
                    if let Some(active) =
                        self.active.as_mut().filter(|active| !active.resume_queued)
                    {
                        active.resume_queued = true;
                        self.awaiting_flush.push(Arc::clone(&active.slot));
                    }
                    return;
                }
                Phase::Poisoned => return,
            }
        }
    }
}

pub(in crate::http) struct TrackedIo<T> {
    inner: T,
    registry: Arc<CommitRegistry>,
}

impl<T> TrackedIo<T> {
    pub(in crate::http) fn new(inner: T, registry: Arc<CommitRegistry>) -> Self {
        Self { inner, registry }
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for TrackedIo<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for TrackedIo<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_write(cx, bytes) {
            Poll::Ready(Ok(count)) => {
                this.registry.accepted(&bytes[..count]);
                Poll::Ready(Ok(count))
            }
            Poll::Ready(Err(error)) => {
                this.registry.cancel();
                Poll::Ready(Err(error))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_write_vectored(cx, bufs) {
            Poll::Ready(Ok(count)) => {
                let mut remaining = count;
                for buf in bufs {
                    let accepted = remaining.min(buf.len());
                    this.registry.accepted(&buf[..accepted]);
                    remaining -= accepted;
                    if remaining == 0 {
                        break;
                    }
                }
                Poll::Ready(Ok(count))
            }
            Poll::Ready(Err(error)) => {
                this.registry.cancel();
                Poll::Ready(Err(error))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_flush(cx) {
            Poll::Ready(Ok(())) => {
                // Flushing matters above TLS: accepted plaintext can still be in
                // TLS's ciphertext buffer. Do not run the next fallible read
                // until a nonempty authenticated prefix has crossed this flush.
                this.registry.flushed();
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(error)) => {
                this.registry.cancel();
                Poll::Ready(Err(error))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_shutdown(cx) {
            Poll::Ready(Ok(())) => {
                this.registry.closed();
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(error)) => {
                this.registry.cancel();
                Poll::Ready(Err(error))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<T> Drop for TrackedIo<T> {
    fn drop(&mut self) {
        self.registry.cancel();
    }
}

#[cfg(test)]
mod tests;
