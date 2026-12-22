// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

/// AWS chunked transfer encoding decoder with optional per-chunk signature verification.
///
/// Wire format:
/// ```text
/// {size-hex}[;chunk-signature={hex}]\r\n
/// {chunk-data}\r\n
/// ...
/// 0[;chunk-signature={hex}]\r\n
/// [trailer-key:trailer-value\r\n]*
/// \r\n
/// ```
use argmin_crypto::hmac::Sha256Key;
use auth::StreamingSigningContext;
#[cfg(test)]
use aws_lc_rs::hmac;

use crate::error::ServerError;

/// Minimum chunk size for non-final chunks (matches AWS S3 behavior).
const MIN_CHUNK_SIZE: usize = 8192;
// AWS accepts a chunk header through a 1 MiB CRLF-terminated line, including
// the delimiter. Count the delimiter separately so split CRLF behaves alike.
const MAX_CHUNKED_LINE_BYTES: usize = 1024 * 1024 - 2;
const MAX_CHUNKED_TRAILER_BYTES: usize = 64 * 1024;
const MAX_CHUNKED_TRAILER_COUNT: usize = 128;
const UPLOAD_PART_TRAILER_EXCESS_LIMIT: u64 = 1024;
pub(crate) const TRAILER_CHUNK_OVERRUN_MESSAGE: &str =
    "Trailer chunk should not be returned back in raw bytes.";

/// Find \r\n starting from `start` in `data`. Returns index of \r.
fn find_crlf(data: &[u8], start: usize) -> Option<usize> {
    let mut i = start;
    while i + 1 < data.len() {
        if data[i] == b'\r' && data[i + 1] == b'\n' {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn chunked_line_too_long() -> MalformedChunkedBodyEvidence {
    MalformedChunkedBodyEvidence::new(format!(
        "chunked line exceeds {MAX_CHUNKED_LINE_BYTES} bytes"
    ))
}

fn chunked_trailers_too_large() -> MalformedChunkedBodyEvidence {
    MalformedChunkedBodyEvidence::new("chunked trailer section exceeds limit".to_string())
}

/// Read one CRLF-terminated line from `pending` plus `wire`.
///
/// Returns `None` when more wire bytes are needed. `pending` is only for
/// header/trailer line fragments; chunk payload bytes are not stored there.
fn read_crlf_line(
    pending: &mut Vec<u8>,
    wire: &mut &[u8],
) -> Result<Option<Vec<u8>>, MalformedChunkedBodyEvidence> {
    if pending.is_empty() {
        if let Some(crlf_pos) = find_crlf(wire, 0) {
            if crlf_pos > MAX_CHUNKED_LINE_BYTES {
                return Err(chunked_line_too_long());
            }
            let line = wire[..crlf_pos].to_vec();
            *wire = &wire[crlf_pos + 2..];
            return Ok(Some(line));
        }
        if wire.len() - usize::from(wire.last() == Some(&b'\r')) > MAX_CHUNKED_LINE_BYTES {
            return Err(chunked_line_too_long());
        }
        pending.extend_from_slice(wire);
        *wire = &[];
        return Ok(None);
    }

    if pending.last() == Some(&b'\r') && wire.first() == Some(&b'\n') {
        if pending.len() - 1 > MAX_CHUNKED_LINE_BYTES {
            return Err(chunked_line_too_long());
        }
        pending.pop();
        let line = std::mem::take(pending);
        *wire = &wire[1..];
        return Ok(Some(line));
    }

    if let Some(crlf_pos) = find_crlf(wire, 0) {
        if pending.len() + crlf_pos > MAX_CHUNKED_LINE_BYTES {
            return Err(chunked_line_too_long());
        }
        pending.extend_from_slice(&wire[..crlf_pos]);
        *wire = &wire[crlf_pos + 2..];
        return Ok(Some(std::mem::take(pending)));
    }

    let ends_with_cr = wire.last().or_else(|| pending.last()) == Some(&b'\r');
    if pending.len() + wire.len() - usize::from(ends_with_cr) > MAX_CHUNKED_LINE_BYTES {
        return Err(chunked_line_too_long());
    }
    pending.extend_from_slice(wire);
    *wire = &[];
    Ok(None)
}

/// Parse a chunk header line into (size, optional signature hex).
fn parse_chunk_header(
    line: &[u8],
) -> Result<(usize, Option<String>), MalformedChunkedBodyEvidence> {
    let line_str = std::str::from_utf8(line)
        .map_err(|_| MalformedChunkedBodyEvidence::new("non-UTF8 chunk header".to_string()))?;

    let (size_part, rest) = match line_str.split_once(';') {
        Some((s, r)) => (s, Some(r)),
        None => (line_str, None),
    };

    let size = usize::from_str_radix(size_part.trim(), 16).map_err(|_| {
        MalformedChunkedBodyEvidence::new(format!("invalid chunk size: {size_part}"))
    })?;

    let sig = rest.and_then(|ext| {
        ext.strip_prefix("chunk-signature=")
            .map(std::string::ToString::to_string)
    });

    Ok((size, sig))
}

/// Verify a single chunk's signature.
///
/// String-to-sign for chunk:
/// ```text
/// AWS4-HMAC-SHA256-PAYLOAD\n{timestamp}\n{scope}\n{prev_sig}\n{sha256("")}\n{sha256(chunk_data)}
/// ```
fn verify_chunk_signature(
    ctx: &StreamingSigningContext,
    prev_sig: &str,
    chunk_data: &[u8],
    claimed_sig: &str,
) -> Result<(), ServerError> {
    let chunk_hash = auth::canonical::sha256_hex(chunk_data);
    verify_chunk_signature_hash(ctx, prev_sig, &chunk_hash, claimed_sig)
}

fn verify_chunk_signature_hash(
    ctx: &StreamingSigningContext,
    prev_sig: &str,
    chunk_hash: &str,
    claimed_sig: &str,
) -> Result<(), ServerError> {
    let empty_hash = auth::canonical::sha256_hex(b"");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256-PAYLOAD\n{}\n{}\n{}\n{}\n{}",
        ctx.timestamp, ctx.scope, prev_sig, empty_hash, chunk_hash
    );

    let key = Sha256Key::new(&ctx.signing_key);
    let expected = key.sign(string_to_sign.as_bytes());
    let expected_hex = hex_encode(&expected);

    if !auth::constant_time_eq(expected_hex.as_bytes(), claimed_sig.as_bytes()) {
        // AWS echoes the chunk string-to-sign and the seed request's
        // canonical request in chunk-signature mismatch bodies.
        return Err(ServerError::Auth(auth::AuthError::SignatureMismatch {
            diagnostics: Some(Box::new(auth::SignatureMismatchDiagnostics {
                access_key_id: ctx.access_key_id.clone(),
                string_to_sign,
                signature_provided: claimed_sig.to_string(),
                canonical_request: Some(ctx.seed_canonical_request.clone()),
            })),
        }));
    }
    Ok(())
}

/// Verify the trailer signature.
///
/// String-to-sign for trailer:
/// ```text
/// AWS4-HMAC-SHA256-TRAILER\n{timestamp}\n{scope}\n{prev_sig}\n{sha256(canonical_trailers)}
/// ```
/// where `canonical_trailers` is the sorted non-signature trailer headers, each as
/// `key:value\n`.
#[allow(clippy::format_collect)]
fn verify_trailer_signature(
    ctx: &StreamingSigningContext,
    prev_sig: &str,
    trailers: &[(String, String)],
) -> Result<(), ServerError> {
    // Separate the trailer signature from the other trailers.
    let claimed_sig = trailers
        .iter()
        .find(|(k, _)| k == "x-amz-trailer-signature")
        .map(|(_, v)| v.as_str());

    // Collect non-signature trailers.
    let content_trailers: Vec<&(String, String)> = trailers
        .iter()
        .filter(|(k, _)| k != "x-amz-trailer-signature")
        .collect();

    // Signed trailer mode requires the signature even when the trailer
    // section is empty. AWS returns IncompleteBody for its absence.
    let claimed_sig = claimed_sig.ok_or(ServerError::IncompleteBody)?;

    // Build canonical trailer string: sorted by key, each line as "key:value\n".
    let mut sorted_trailers = content_trailers;
    sorted_trailers.sort_by(|a, b| a.0.cmp(&b.0));
    let canonical: String = sorted_trailers
        .iter()
        .map(|(k, v)| format!("{k}:{v}\n"))
        .collect();

    let trailer_hash = auth::canonical::sha256_hex(canonical.as_bytes());
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256-TRAILER\n{}\n{}\n{}\n{}",
        ctx.timestamp, ctx.scope, prev_sig, trailer_hash
    );

    let key = Sha256Key::new(&ctx.signing_key);
    let expected = key.sign(string_to_sign.as_bytes());
    let expected_hex = hex_encode(&expected);

    if !auth::constant_time_eq(expected_hex.as_bytes(), claimed_sig.as_bytes()) {
        // AWS echoes the chunk string-to-sign and the seed request's
        // canonical request in chunk-signature mismatch bodies.
        return Err(ServerError::Auth(auth::AuthError::SignatureMismatch {
            diagnostics: Some(Box::new(auth::SignatureMismatchDiagnostics {
                access_key_id: ctx.access_key_id.clone(),
                string_to_sign,
                signature_provided: claimed_sig.to_string(),
                canonical_request: Some(ctx.seed_canonical_request.clone()),
            })),
        }));
    }
    Ok(())
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

/// Incremental aws-chunked decoder for streaming write paths.
///
/// Accepts wire bytes incrementally via `feed()` and yields decoded payload
/// bytes. Handles per-chunk signature verification and trailer parsing.
pub struct IncrementalChunkedDecoder {
    streaming: Option<StreamingSigningContext>,
    trailer_mode: bool,
    prev_sig: Option<String>,
    chunk_number: usize,
    prev_chunk_size: Option<usize>,
    decoded_length: Option<DecodedLengthBudget>,
    completed_shortfall: Option<DecodedShortfall>,
    completed_overrun: Option<DecodedOverrun>,
    defer_signed_length_until_body_complete: bool,
    truncate_trailer_overrun: bool,
    put_trailer_overrun_inside_chunk: bool,
    completed_trailer_overrun: bool,
    current_chunk_hash: Option<checksum::sha256::Sha256>,
    buf: Vec<u8>,
    state: ChunkedDecoderState,
    trailers: Vec<(String, String)>,
    trailer_bytes: usize,
    trailer_count: usize,
}

struct DecodedLengthBudget {
    expected: u64,
    remaining: u64,
    provided: u64,
}

/// Byte counts from a decoder that reached a valid end before its declared
/// decoded length. Callers can inspect but cannot manufacture this evidence.
#[derive(Debug)]
pub(crate) struct DecodedShortfall {
    expected: u64,
    provided: u64,
}

impl DecodedShortfall {
    pub(crate) fn counts(&self) -> (u64, u64) {
        (self.expected, self.provided)
    }
}

/// Byte counts from a fully parsed body whose decoded payload
/// exceeded the declared length. Only the decoder can construct this evidence.
#[derive(Debug)]
pub(crate) struct DecodedOverrun {
    expected: u64,
    provided: u64,
}

impl DecodedOverrun {
    pub(crate) fn counts(&self) -> (u64, u64) {
        (self.expected, self.provided)
    }
}

#[derive(Debug)]
pub(crate) struct DecodedTrailerOverrun {
    _private: (),
}

/// A short non-final chunk observed by this decoder. Only the decoder can
/// bind the chunk number and size to a parsed wire body.
#[derive(Debug)]
pub(crate) struct InvalidChunkSizeEvidence {
    chunk: usize,
    chunk_size: usize,
    min_size: usize,
}

#[derive(Debug)]
pub(crate) struct MalformedChunkedBodyEvidence {
    reason: String,
}

impl MalformedChunkedBodyEvidence {
    fn new(reason: String) -> Self {
        Self { reason }
    }

    pub(crate) fn into_source(self) -> ServerError {
        ServerError::MalformedChunkedBody {
            reason: self.reason,
        }
    }
}

fn validate_decoded_length(expected: u64, actual: u64) -> Result<(), MalformedChunkedBodyEvidence> {
    if expected == actual {
        return Ok(());
    }
    Err(MalformedChunkedBodyEvidence::new(format!(
        "decoded content length mismatch: expected {expected}, got {actual}"
    )))
}

impl InvalidChunkSizeEvidence {
    pub(crate) fn into_source(self) -> ServerError {
        ServerError::InvalidChunkSize {
            chunk: self.chunk,
            chunk_size: self.chunk_size,
            min_size: self.min_size,
        }
    }
}

#[derive(Debug)]
pub(crate) enum ChunkedDecodeFailure {
    Other(ServerError),
    InvalidChunkSize(InvalidChunkSizeEvidence),
    Malformed(MalformedChunkedBodyEvidence),
    Shortfall(DecodedShortfall),
    Overrun(DecodedOverrun),
    TrailerOverrun(DecodedTrailerOverrun),
}

#[derive(Debug)]
enum ChunkedDecoderState {
    /// Waiting for chunk header line.
    ReadingHeader,
    /// Reading chunk data bytes. `remaining` bytes left to read in current chunk.
    ReadingData {
        chunk_size: usize,
        remaining: usize,
        sig: Option<String>,
    },
    /// Consumed chunk data, expecting \r\n after it.
    ExpectingDataCrlf { seen_cr: bool },
    /// Reading trailers after terminal chunk.
    ReadingTrailers,
    /// A decoding error is terminal; partially consumed state cannot be resumed.
    Failed,
    /// Decoding complete.
    Done,
}

/// A decoder that reached terminal framing. Only this value can compare the
/// declared length with bytes accepted by the write.
pub(crate) struct CompletedChunkedBody {
    expected_decoded_len: Option<u64>,
    trailers: Vec<(String, String)>,
    shortfall: Option<DecodedShortfall>,
    overrun: Option<DecodedOverrun>,
}

pub(crate) enum CompletedChunkedBodyFailure {
    Malformed(MalformedChunkedBodyEvidence),
    Shortfall(DecodedShortfall),
    Overrun(DecodedOverrun),
}

impl CompletedChunkedBody {
    pub(crate) fn trailers(&self) -> &[(String, String)] {
        &self.trailers
    }

    pub(crate) fn into_trailers(self) -> Vec<(String, String)> {
        self.trailers
    }

    pub(crate) fn validate_ingested_size(
        self,
        actual: u64,
    ) -> Result<Vec<(String, String)>, CompletedChunkedBodyFailure> {
        if let Some(shortfall) = self.shortfall {
            return Err(CompletedChunkedBodyFailure::Shortfall(shortfall));
        }
        if let Some(overrun) = self.overrun {
            return Err(CompletedChunkedBodyFailure::Overrun(overrun));
        }
        if let Some(expected) = self.expected_decoded_len {
            validate_decoded_length(expected, actual)
                .map_err(CompletedChunkedBodyFailure::Malformed)?;
        }
        Ok(self.trailers)
    }
}

impl IncrementalChunkedDecoder {
    #[must_use]
    pub fn new(streaming: Option<StreamingSigningContext>, trailer_mode: bool) -> Self {
        Self::new_with_expected_len(streaming, trailer_mode, None)
    }

    #[must_use]
    pub fn new_with_expected_len(
        streaming: Option<StreamingSigningContext>,
        trailer_mode: bool,
        expected_decoded_len: Option<u64>,
    ) -> Self {
        let prev_sig = streaming.as_ref().map(|s| s.seed_signature.clone());
        Self {
            streaming,
            trailer_mode,
            prev_sig,
            chunk_number: 0,
            prev_chunk_size: None,
            decoded_length: expected_decoded_len.map(|expected| DecodedLengthBudget {
                expected,
                remaining: expected,
                provided: 0,
            }),
            completed_shortfall: None,
            completed_overrun: None,
            defer_signed_length_until_body_complete: false,
            truncate_trailer_overrun: false,
            put_trailer_overrun_inside_chunk: false,
            completed_trailer_overrun: false,
            current_chunk_hash: None,
            buf: Vec::new(),
            state: ChunkedDecoderState::ReadingHeader,
            trailers: Vec::new(),
            trailer_bytes: 0,
            trailer_count: 0,
        }
    }

    /// UploadPart trailer mode uses the declared decoded length as the part
    /// boundary. AWS authenticates the whole wire chunk but checksums and
    /// stores only the declared prefix.
    pub(crate) fn for_upload_part(mut self) -> Self {
        self.truncate_trailer_overrun = self.trailer_mode;
        self.defer_signed_length_until_body_complete =
            self.streaming.is_some() && !self.trailer_mode;
        self
    }

    /// PUT must consume all HTTP body bytes before deciding a signed
    /// non-trailer decoded-length error; later framing bytes take precedence.
    pub(crate) fn for_put(mut self) -> Self {
        self.defer_signed_length_until_body_complete =
            self.streaming.is_some() && !self.trailer_mode;
        self
    }

    /// Feed wire bytes and extract decoded payload.
    ///
    /// Returns decoded payload bytes extracted from this batch. May return
    /// an empty vec if the wire data doesn't complete any payload chunks.
    ///
    /// Production callers should feed bounded wire slices. The decoder does not
    /// retain chunk payload bytes between calls, but the returned payload is
    /// owned so async callers never hold a decoder borrow across `.await`.
    /// Any decoding error is terminal. Later calls return an error without
    /// consuming input or releasing payload.
    pub fn feed(&mut self, wire: &[u8]) -> Result<Vec<u8>, ServerError> {
        self.feed_scoped(wire).map_err(|failure| match failure {
            ChunkedDecodeFailure::Other(error) => error,
            ChunkedDecodeFailure::InvalidChunkSize(evidence) => evidence.into_source(),
            ChunkedDecodeFailure::Malformed(evidence) => evidence.into_source(),
            ChunkedDecodeFailure::Shortfall(_) => ServerError::IncompleteBody,
            ChunkedDecodeFailure::Overrun(_) => ServerError::IncompleteBody,
            ChunkedDecodeFailure::TrailerOverrun(_) => ServerError::InvalidRequest {
                reason: TRAILER_CHUNK_OVERRUN_MESSAGE.to_string(),
            },
        })
    }

    pub(crate) fn feed_scoped(&mut self, wire: &[u8]) -> Result<Vec<u8>, ChunkedDecodeFailure> {
        if matches!(self.state, ChunkedDecoderState::Failed) {
            return Err(ChunkedDecodeFailure::Malformed(
                MalformedChunkedBodyEvidence::new("chunked decoder previously failed".to_string()),
            ));
        }
        let result = self.feed_inner(wire);
        if result.is_err() {
            self.state = ChunkedDecoderState::Failed;
            self.current_chunk_hash = None;
        }
        let payload = result?;
        if !self.defer_signed_length_until_body_complete {
            if let Some(shortfall) = self.completed_shortfall.take() {
                self.state = ChunkedDecoderState::Failed;
                return Err(ChunkedDecodeFailure::Shortfall(shortfall));
            }
        }
        if self.completed_trailer_overrun {
            self.state = ChunkedDecoderState::Failed;
            return Err(ChunkedDecodeFailure::TrailerOverrun(
                DecodedTrailerOverrun { _private: () },
            ));
        }
        if !self.defer_signed_length_until_body_complete {
            if let Some(overrun) = self.completed_overrun.take() {
                self.state = ChunkedDecoderState::Failed;
                return Err(ChunkedDecodeFailure::Overrun(overrun));
            }
        }
        Ok(payload)
    }

    fn feed_inner(&mut self, mut wire: &[u8]) -> Result<Vec<u8>, ChunkedDecodeFailure> {
        if matches!(self.state, ChunkedDecoderState::Done) {
            return if wire.is_empty() || self.trailer_mode {
                Ok(Vec::new())
            } else {
                Err(ChunkedDecodeFailure::Malformed(
                    MalformedChunkedBodyEvidence::new(
                        "data after chunked body complete".to_string(),
                    ),
                ))
            };
        }
        let mut payload = Vec::new();

        loop {
            match self.state {
                ChunkedDecoderState::ReadingHeader => {
                    let Some(line) = read_crlf_line(&mut self.buf, &mut wire)
                        .map_err(ChunkedDecodeFailure::Malformed)?
                    else {
                        break;
                    };
                    let (chunk_size, chunk_sig) =
                        parse_chunk_header(&line).map_err(ChunkedDecodeFailure::Malformed)?;

                    // Signed mode requires chunk-signature on every chunk.
                    if self.streaming.is_some() && chunk_sig.is_none() {
                        return Err(ChunkedDecodeFailure::Malformed(
                            MalformedChunkedBodyEvidence::new(
                                "missing chunk-signature in signed chunked upload".to_string(),
                            ),
                        ));
                    }

                    if chunk_size == 0 {
                        if let Some(budget) = &self.decoded_length {
                            if budget.remaining != 0 && self.streaming.is_none() {
                                self.completed_shortfall = Some(DecodedShortfall {
                                    expected: budget.expected,
                                    provided: budget.expected - budget.remaining,
                                });
                                self.state = ChunkedDecoderState::Done;
                                break;
                            }
                        }
                        // Terminal chunk.
                        if let Some(ref ctx) = self.streaming {
                            let sig = chunk_sig.as_deref().unwrap();
                            verify_chunk_signature(
                                ctx,
                                self.prev_sig.as_deref().unwrap(),
                                b"",
                                sig,
                            )
                            .map_err(ChunkedDecodeFailure::Other)?;
                            self.prev_sig = Some(sig.to_string());
                        }
                        self.state = ChunkedDecoderState::ReadingTrailers;
                        continue;
                    }

                    // Validate minimum chunk size for non-final data chunks.
                    if let Some(prev_size) = self.prev_chunk_size {
                        if prev_size < MIN_CHUNK_SIZE {
                            return Err(ChunkedDecodeFailure::InvalidChunkSize(
                                InvalidChunkSizeEvidence {
                                    chunk: self.chunk_number,
                                    chunk_size: prev_size,
                                    min_size: MIN_CHUNK_SIZE,
                                },
                            ));
                        }
                    }

                    if self.trailer_mode && !self.truncate_trailer_overrun {
                        if let Some(budget) = &self.decoded_length {
                            let chunk_size_u64 = u64::try_from(chunk_size).unwrap_or(u64::MAX);
                            if budget.remaining != 0 && chunk_size_u64 > budget.remaining {
                                self.put_trailer_overrun_inside_chunk = true;
                            }
                        }
                    }

                    self.current_chunk_hash = self
                        .streaming
                        .as_ref()
                        .map(|_| checksum::sha256::Sha256::new());
                    self.state = ChunkedDecoderState::ReadingData {
                        chunk_size,
                        remaining: chunk_size,
                        sig: chunk_sig,
                    };
                }
                ChunkedDecoderState::ReadingData {
                    chunk_size,
                    ref mut remaining,
                    ref sig,
                } => {
                    if wire.is_empty() {
                        break;
                    }
                    let take = (*remaining).min(wire.len());
                    let chunk_data = &wire[..take];
                    let accepted = self.decoded_length.as_ref().map_or(take, |budget| {
                        take.min(usize::try_from(budget.remaining).unwrap_or(usize::MAX))
                    });
                    if let Some(ref mut ctx) = self.current_chunk_hash {
                        ctx.update(chunk_data);
                    }
                    if let Some(budget) = &mut self.decoded_length {
                        let take = u64::try_from(take).expect("usize fits in u64");
                        budget.provided = budget
                            .provided
                            .checked_add(take)
                            .ok_or(ServerError::ObjectTooLarge {
                                size: u64::MAX,
                                max: budget.expected,
                            })
                            .map_err(ChunkedDecodeFailure::Other)?;
                        budget.remaining = budget.remaining.saturating_sub(take);
                    }
                    payload.extend_from_slice(&chunk_data[..accepted]);
                    wire = &wire[take..];
                    *remaining -= take;
                    if *remaining != 0 {
                        break;
                    }

                    // Verify chunk signature.
                    if let Some(ref ctx) = self.streaming {
                        let s = sig.as_deref().unwrap();
                        let chunk_hash = self
                            .current_chunk_hash
                            .take()
                            .expect("signed chunks must have hash context")
                            .finalize();
                        let chunk_hash_hex = hex_encode(&chunk_hash);
                        verify_chunk_signature_hash(
                            ctx,
                            self.prev_sig.as_deref().unwrap(),
                            &chunk_hash_hex,
                            s,
                        )
                        .map_err(ChunkedDecodeFailure::Other)?;
                        self.prev_sig = Some(s.to_string());
                    }

                    if self.put_trailer_overrun_inside_chunk {
                        self.completed_trailer_overrun = true;
                        return Ok(payload);
                    }
                    if self.truncate_trailer_overrun
                        && self.decoded_length.as_ref().is_some_and(|budget| {
                            budget.provided.saturating_sub(budget.expected)
                                > UPLOAD_PART_TRAILER_EXCESS_LIMIT
                        })
                    {
                        return Err(ChunkedDecodeFailure::Other(
                            ServerError::MalformedTrailerError {
                                reason: "decoded data exceeds UploadPart trailer allowance"
                                    .to_string(),
                            },
                        ));
                    }

                    self.prev_chunk_size = Some(chunk_size);
                    self.chunk_number += 1;

                    self.state = ChunkedDecoderState::ExpectingDataCrlf { seen_cr: false };
                }
                ChunkedDecoderState::ExpectingDataCrlf { ref mut seen_cr } => {
                    if !*seen_cr {
                        let Some((&b, rest)) = wire.split_first() else {
                            break;
                        };
                        if b != b'\r' {
                            return Err(ChunkedDecodeFailure::Malformed(
                                MalformedChunkedBodyEvidence::new(
                                    "missing CRLF after chunk data".to_string(),
                                ),
                            ));
                        }
                        wire = rest;
                        *seen_cr = true;
                    }
                    let Some((&b, rest)) = wire.split_first() else {
                        break;
                    };
                    if b != b'\n' {
                        return Err(ChunkedDecodeFailure::Malformed(
                            MalformedChunkedBodyEvidence::new(
                                "missing CRLF after chunk data".to_string(),
                            ),
                        ));
                    }
                    wire = rest;
                    self.state = ChunkedDecoderState::ReadingHeader;
                }
                ChunkedDecoderState::ReadingTrailers => {
                    // Try to parse trailer lines until empty line.
                    loop {
                        let Some(line) = read_crlf_line(&mut self.buf, &mut wire)
                            .map_err(ChunkedDecodeFailure::Malformed)?
                        else {
                            return Ok(payload); // Need more data
                        };
                        if line.is_empty() {
                            // Verify trailer signature if needed.
                            if self.trailer_mode {
                                if let Some(ref ctx) = self.streaming {
                                    verify_trailer_signature(
                                        ctx,
                                        self.prev_sig.as_deref().unwrap(),
                                        &self.trailers,
                                    )
                                    .map_err(ChunkedDecodeFailure::Other)?;
                                    // Only signed mode consumes the signature. In
                                    // unsigned mode it is undeclared trailer data.
                                    self.trailers
                                        .retain(|(k, _)| k != "x-amz-trailer-signature");
                                }
                            }

                            if let Some(budget) = &self.decoded_length {
                                if budget.provided < budget.expected {
                                    self.completed_shortfall = Some(DecodedShortfall {
                                        expected: budget.expected,
                                        provided: budget.provided,
                                    });
                                } else if budget.provided > budget.expected
                                    && !self.truncate_trailer_overrun
                                {
                                    self.completed_overrun = Some(DecodedOverrun {
                                        expected: budget.expected,
                                        provided: budget.provided,
                                    });
                                }
                            }

                            self.state = ChunkedDecoderState::Done;
                            break;
                        }

                        self.trailer_count += 1;
                        self.trailer_bytes += line.len() + 2;
                        if self.trailer_count > MAX_CHUNKED_TRAILER_COUNT
                            || self.trailer_bytes > MAX_CHUNKED_TRAILER_BYTES
                        {
                            return Err(ChunkedDecodeFailure::Malformed(
                                chunked_trailers_too_large(),
                            ));
                        }

                        let line_str = match std::str::from_utf8(&line) {
                            Ok(text) => std::borrow::Cow::Borrowed(text),
                            Err(_) => {
                                // An unsigned checksum trailer with invalid value
                                // bytes is a checksum rejection, not broken framing.
                                // Keep it for the selected checksum verifier.
                                let checksum_value = self.trailer_mode
                                    && self.streaming.is_none()
                                    && line.iter().position(|&byte| byte == b':').is_some_and(
                                        |colon| {
                                            std::str::from_utf8(&line[..colon])
                                                .ok()
                                                .and_then(
                                                    checksum::ChecksumAlgorithm::from_header_name,
                                                )
                                                .is_some()
                                        },
                                    );
                                if !checksum_value {
                                    return Err(ChunkedDecodeFailure::Malformed(
                                        MalformedChunkedBodyEvidence::new(
                                            "non-UTF8 trailer".to_string(),
                                        ),
                                    ));
                                }
                                String::from_utf8_lossy(&line)
                            }
                        };

                        if let Some((key, value)) = line_str.split_once(':') {
                            self.trailers
                                .push((key.trim().to_ascii_lowercase(), value.trim().to_string()));
                        } else {
                            return Err(ChunkedDecodeFailure::Other(ServerError::IncompleteBody));
                        }
                    }
                    break;
                }
                ChunkedDecoderState::Failed => {
                    unreachable!("feed rejects failed decoders before processing input")
                }
                ChunkedDecoderState::Done => break,
            }
        }

        if matches!(self.state, ChunkedDecoderState::Done)
            && !wire.is_empty()
            && !self.trailer_mode
            && (self.streaming.is_some() || self.completed_shortfall.is_none())
        {
            return Err(ChunkedDecodeFailure::Malformed(
                MalformedChunkedBodyEvidence::new("data after chunked body complete".to_string()),
            ));
        }
        Ok(payload)
    }

    /// Check if decoding is complete (terminal chunk + trailers processed).
    #[must_use]
    pub fn is_done(&self) -> bool {
        matches!(self.state, ChunkedDecoderState::Done)
    }

    pub(crate) fn into_completed(self) -> Option<CompletedChunkedBody> {
        if !self.is_done() {
            return None;
        }
        Some(CompletedChunkedBody {
            expected_decoded_len: self.decoded_length.as_ref().map(|budget| budget.expected),
            trailers: self.trailers,
            shortfall: self.completed_shortfall,
            overrun: self.completed_overrun,
        })
    }

    /// Consume the decoder and return trailers. Panics if not done.
    #[must_use]
    pub fn into_trailers(self) -> Vec<(String, String)> {
        self.trailers
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct DecodedBody {
        data: Vec<u8>,
        trailers: Vec<(String, String)>,
    }

    /// Convenience adapter for tests that have a complete wire body in memory.
    /// Decoding and signature verification are performed by the production
    /// incremental state machine.
    fn decode_chunked_body(
        wire: &[u8],
        streaming: Option<&StreamingSigningContext>,
        trailer_mode: bool,
    ) -> Result<DecodedBody, ServerError> {
        let mut decoder = IncrementalChunkedDecoder::new(streaming.cloned(), trailer_mode);
        let data = decoder.feed(wire)?;
        if !decoder.is_done() {
            return Err(ServerError::IncompleteBody);
        }
        Ok(DecodedBody {
            data,
            trailers: decoder.into_trailers(),
        })
    }

    #[test]
    fn decode_unsigned_single_chunk() {
        let wire = b"5\r\nhello\r\n0\r\n\r\n";
        let result = decode_chunked_body(wire, None, false).unwrap();
        assert_eq!(result.data, b"hello");
        assert!(result.trailers.is_empty());
    }

    #[test]
    fn decode_unsigned_multiple_chunks() {
        // Non-final chunks must be >= 8192 bytes.
        let chunk1 = vec![b'A'; 8192];
        let chunk2 = b"tail";
        let mut wire = Vec::new();
        wire.extend_from_slice(format!("{:x}\r\n", chunk1.len()).as_bytes());
        wire.extend_from_slice(&chunk1);
        wire.extend_from_slice(b"\r\n");
        wire.extend_from_slice(format!("{:x}\r\n", chunk2.len()).as_bytes());
        wire.extend_from_slice(chunk2);
        wire.extend_from_slice(b"\r\n0\r\n\r\n");
        let result = decode_chunked_body(&wire, None, false).unwrap();
        let mut expected = chunk1;
        expected.extend_from_slice(chunk2);
        assert_eq!(result.data, expected);
    }

    #[test]
    fn decode_small_non_final_chunk_rejected() {
        // Two small chunks — the first (5 bytes) should be rejected since a second follows.
        let wire = b"5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n";
        let err = decode_chunked_body(wire, None, false).unwrap_err();
        assert!(matches!(err, ServerError::InvalidChunkSize { .. }));

        let mut decoder = IncrementalChunkedDecoder::new(None, false);
        let ChunkedDecodeFailure::InvalidChunkSize(evidence) =
            decoder.feed_scoped(wire).unwrap_err()
        else {
            panic!("the decoder must return owned chunk-size evidence");
        };
        assert!(matches!(
            evidence.into_source(),
            ServerError::InvalidChunkSize {
                chunk: 1,
                chunk_size: 5,
                min_size: 8192
            }
        ));
    }

    #[test]
    fn decode_unsigned_with_trailers() {
        let wire = b"5\r\nhello\r\n0\r\nx-amz-checksum-crc32:abcd1234\r\n\r\n";
        let result = decode_chunked_body(wire, None, false).unwrap();
        assert_eq!(result.data, b"hello");
        assert_eq!(result.trailers.len(), 1);
        assert_eq!(result.trailers[0].0, "x-amz-checksum-crc32");
        assert_eq!(result.trailers[0].1, "abcd1234");
    }

    #[test]
    fn terminal_trailer_mode_ignores_extra_bytes_across_feeds() {
        for split in [false, true] {
            let mut dec = IncrementalChunkedDecoder::new(None, true);
            if split {
                dec.feed_scoped(b"0\r\n\r\n").unwrap();
                dec.feed_scoped(b"extra").unwrap();
            } else {
                dec.feed_scoped(b"0\r\n\r\nextra").unwrap();
            }
            assert!(dec.into_completed().is_some());
        }
    }

    #[test]
    fn decode_unsigned_empty_body() {
        let wire = b"0\r\n\r\n";
        let result = decode_chunked_body(wire, None, false).unwrap();
        assert!(result.data.is_empty());
        assert!(result.trailers.is_empty());
    }

    #[test]
    fn decode_malformed_no_crlf() {
        let wire = b"5\r\nhello";
        assert!(decode_chunked_body(wire, None, false).is_err());
    }

    #[test]
    fn decode_malformed_bad_hex() {
        let wire = b"zz\r\n\r\n";
        assert!(decode_chunked_body(wire, None, false).is_err());
    }

    #[test]
    fn incremental_malformed_header_has_decoder_owned_evidence() {
        for (wire, expected_reason) in [
            (b"zz\r\n".as_slice(), "invalid chunk size: zz"),
            (&b"\xff\r\n"[..], "non-UTF8 chunk header"),
            (&b"1\r\nx!"[..], "missing CRLF after chunk data"),
        ] {
            let mut dec = IncrementalChunkedDecoder::new(None, false);
            let ChunkedDecodeFailure::Malformed(evidence) = dec.feed_scoped(wire).unwrap_err()
            else {
                panic!("expected malformed decoder evidence for {wire:?}");
            };
            assert!(matches!(
                evidence.into_source(),
                ServerError::MalformedChunkedBody { reason } if reason == expected_reason
            ));
        }
    }

    #[test]
    fn decode_signed_chunk_verification() {
        // Build a properly signed chunked body and verify it decodes.
        let chunk_data = b"Hello";
        let secret = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
        let date = "20130524";
        let region = "us-east-1";
        let service = "s3";
        let timestamp = "20130524T000000Z";
        let scope = format!("{date}/{region}/{service}/aws4_request");

        // Derive signing key.
        let signing_key = auth::sigv4::derive_signing_key(
            &auth::SecretKey::new(secret.to_string()),
            date,
            region,
            service,
        );
        let mut key_bytes = [0u8; 32];
        key_bytes.copy_from_slice(signing_key.as_ref());

        // Compute seed signature (normally from the Authorization header).
        let seed_sig = "seed0000000000000000000000000000000000000000000000000000000000ab";

        let ctx = StreamingSigningContext {
            signing_key: key_bytes,
            seed_signature: seed_sig.to_string(),
            scope: scope.clone(),
            timestamp: timestamp.to_string(),
            access_key_id: "AKIDEXAMPLE".to_string(),
            seed_canonical_request:
                "PUT\\n/\\n\\nhost:h\\n\\nhost\\nSTREAMING-AWS4-HMAC-SHA256-PAYLOAD".to_string(),
        };

        // Compute chunk signature.
        let empty_hash = auth::canonical::sha256_hex(b"");
        let chunk_hash = auth::canonical::sha256_hex(chunk_data);
        let sts = format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{timestamp}\n{scope}\n{seed_sig}\n{empty_hash}\n{chunk_hash}"
        );
        let key = hmac::Key::new(hmac::HMAC_SHA256, &key_bytes);
        let chunk_sig = hex_encode(hmac::sign(&key, sts.as_bytes()).as_ref());

        // Compute terminal chunk signature (size=0, data=empty).
        let terminal_hash = auth::canonical::sha256_hex(b"");
        let sts_terminal = format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{timestamp}\n{scope}\n{chunk_sig}\n{empty_hash}\n{terminal_hash}"
        );
        let terminal_sig = hex_encode(hmac::sign(&key, sts_terminal.as_bytes()).as_ref());

        let wire = format!(
            "5;chunk-signature={chunk_sig}\r\nHello\r\n0;chunk-signature={terminal_sig}\r\n\r\n"
        );

        let result = decode_chunked_body(wire.as_bytes(), Some(&ctx), false).unwrap();
        assert_eq!(result.data, b"Hello");

        for split in [false, true] {
            let mut dec = IncrementalChunkedDecoder::new(Some(ctx.clone()), false);
            if split {
                dec.feed_scoped(wire.as_bytes()).unwrap();
                assert!(dec.is_done());
                assert!(matches!(
                    dec.feed_scoped(b"x"),
                    Err(ChunkedDecodeFailure::Malformed(_))
                ));
            } else {
                let mut with_extra = wire.as_bytes().to_vec();
                with_extra.push(b'x');
                assert!(matches!(
                    dec.feed_scoped(&with_extra),
                    Err(ChunkedDecodeFailure::Malformed(_))
                ));
            }
            assert!(dec.into_completed().is_none());
        }
    }

    #[test]
    fn put_signed_length_waits_for_complete_body_before_reporting_counts() {
        let data = b"abc";
        let (ctx, data_sig, terminal_sig) = signed_chunk_fixture(data);
        let wire = format!(
            "3;chunk-signature={data_sig}\r\nabc\r\n0;chunk-signature={terminal_sig}\r\n\r\n"
        );
        for expected in [2, 4] {
            for split in [false, true] {
                let mut dec = IncrementalChunkedDecoder::new_with_expected_len(
                    Some(ctx.clone()),
                    false,
                    Some(expected),
                )
                .for_put();
                if split {
                    dec.feed_scoped(wire.as_bytes()).unwrap();
                    assert!(dec.is_done());
                    assert!(matches!(
                        dec.feed_scoped(b"x"),
                        Err(ChunkedDecodeFailure::Malformed(_))
                    ));
                } else {
                    let mut with_extra = wire.as_bytes().to_vec();
                    with_extra.push(b'x');
                    assert!(matches!(
                        dec.feed_scoped(&with_extra),
                        Err(ChunkedDecodeFailure::Malformed(_))
                    ));
                }
                assert!(dec.into_completed().is_none());
            }

            let mut clean = IncrementalChunkedDecoder::new_with_expected_len(
                Some(ctx.clone()),
                false,
                Some(expected),
            )
            .for_put();
            clean.feed_scoped(wire.as_bytes()).unwrap();
            let completed = clean.into_completed().unwrap();
            let failure = completed
                .validate_ingested_size(expected.min(3))
                .unwrap_err();
            assert!(matches!(
                (expected, failure),
                (2, CompletedChunkedBodyFailure::Overrun(_))
                    | (4, CompletedChunkedBodyFailure::Shortfall(_))
            ));
        }
    }

    #[test]
    fn upload_part_signed_length_waits_for_trailing_wire_bytes() {
        let data = b"abc";
        let (ctx, data_sig, terminal_sig) = signed_chunk_fixture(data);
        let wire = format!(
            "3;chunk-signature={data_sig}\r\nabc\r\n0;chunk-signature={terminal_sig}\r\n\r\n"
        );
        for expected in [2, 3, 4] {
            for split in [false, true] {
                let mut dec = IncrementalChunkedDecoder::new_with_expected_len(
                    Some(ctx.clone()),
                    false,
                    Some(expected),
                )
                .for_upload_part();
                if split {
                    dec.feed_scoped(wire.as_bytes()).unwrap();
                    dec.feed_scoped(b"x").unwrap_err();
                } else {
                    let mut with_extra = wire.as_bytes().to_vec();
                    with_extra.push(b'x');
                    dec.feed_scoped(&with_extra).unwrap_err();
                }
                assert!(dec.into_completed().is_none(), "{expected} {split}");
            }
        }
    }

    #[test]
    fn decode_signed_bad_signature_rejected() {
        let ctx = StreamingSigningContext {
            signing_key: [0u8; 32],
            seed_signature: "0".repeat(64),
            scope: "20130524/us-east-1/s3/aws4_request".to_string(),
            timestamp: "20130524T000000Z".to_string(),
            access_key_id: "AKIDEXAMPLE".to_string(),
            seed_canonical_request: "PUT\n/\n\nhost:h\n\nhost\nSTREAMING-AWS4-HMAC-SHA256-PAYLOAD"
                .to_string(),
        };

        let wire = format!(
            "5;chunk-signature={}\r\nHello\r\n0;chunk-signature={}\r\n\r\n",
            "bad".repeat(21) + "b",
            "bad".repeat(21) + "b",
        );

        let err = decode_chunked_body(wire.as_bytes(), Some(&ctx), false).unwrap_err();
        assert!(matches!(
            err,
            ServerError::Auth(auth::AuthError::SignatureMismatch { .. })
        ));
    }

    #[test]
    fn decode_signed_missing_chunk_signature_rejected() {
        // In signed mode, chunks without ;chunk-signature=... must be rejected.
        let ctx = StreamingSigningContext {
            signing_key: [0u8; 32],
            seed_signature: "0".repeat(64),
            scope: "20130524/us-east-1/s3/aws4_request".to_string(),
            timestamp: "20130524T000000Z".to_string(),
            access_key_id: "AKIDEXAMPLE".to_string(),
            seed_canonical_request: "PUT\n/\n\nhost:h\n\nhost\nSTREAMING-AWS4-HMAC-SHA256-PAYLOAD"
                .to_string(),
        };

        // No chunk-signature on data chunk.
        let wire = b"5\r\nHello\r\n0\r\n\r\n";
        let mut dec = IncrementalChunkedDecoder::new(Some(ctx), false);
        let ChunkedDecodeFailure::Malformed(evidence) = dec.feed_scoped(wire).unwrap_err() else {
            panic!("missing signed chunk signature must have decoder evidence");
        };
        assert!(matches!(
            evidence.into_source(),
            ServerError::MalformedChunkedBody { reason }
                if reason == "missing chunk-signature in signed chunked upload"
        ));
    }

    #[test]
    fn decode_signed_with_valid_trailer_signature() {
        let chunk_data = b"Hello";
        let secret = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
        let date = "20130524";
        let region = "us-east-1";
        let service = "s3";
        let timestamp = "20130524T000000Z";
        let scope = format!("{date}/{region}/{service}/aws4_request");

        let signing_key = auth::sigv4::derive_signing_key(
            &auth::SecretKey::new(secret.to_string()),
            date,
            region,
            service,
        );
        let mut key_bytes = [0u8; 32];
        key_bytes.copy_from_slice(signing_key.as_ref());

        let seed_sig = "seed0000000000000000000000000000000000000000000000000000000000ab";

        let ctx = StreamingSigningContext {
            signing_key: key_bytes,
            seed_signature: seed_sig.to_string(),
            scope: scope.clone(),
            timestamp: timestamp.to_string(),
            access_key_id: "AKIDEXAMPLE".to_string(),
            seed_canonical_request:
                "PUT\\n/\\n\\nhost:h\\n\\nhost\\nSTREAMING-AWS4-HMAC-SHA256-PAYLOAD".to_string(),
        };

        let empty_hash = auth::canonical::sha256_hex(b"");
        let chunk_hash = auth::canonical::sha256_hex(chunk_data);
        let key = hmac::Key::new(hmac::HMAC_SHA256, &key_bytes);

        // Chunk signature.
        let sts = format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{timestamp}\n{scope}\n{seed_sig}\n{empty_hash}\n{chunk_hash}"
        );
        let chunk_sig = hex_encode(hmac::sign(&key, sts.as_bytes()).as_ref());

        // Terminal chunk signature.
        let terminal_hash = auth::canonical::sha256_hex(b"");
        let sts_terminal = format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{timestamp}\n{scope}\n{chunk_sig}\n{empty_hash}\n{terminal_hash}"
        );
        let terminal_sig = hex_encode(hmac::sign(&key, sts_terminal.as_bytes()).as_ref());

        // Trailer signature: AWS4-HMAC-SHA256-TRAILER\n{ts}\n{scope}\n{terminal_sig}\n{sha256(canonical_trailers)}
        let canonical_trailers = "x-amz-checksum-crc32:abcd1234\n";
        let trailer_hash = auth::canonical::sha256_hex(canonical_trailers.as_bytes());
        let sts_trailer = format!(
            "AWS4-HMAC-SHA256-TRAILER\n{timestamp}\n{scope}\n{terminal_sig}\n{trailer_hash}"
        );
        let trailer_sig = hex_encode(hmac::sign(&key, sts_trailer.as_bytes()).as_ref());

        let wire = format!(
            "5;chunk-signature={chunk_sig}\r\nHello\r\n0;chunk-signature={terminal_sig}\r\nx-amz-checksum-crc32:abcd1234\r\nx-amz-trailer-signature:{trailer_sig}\r\n\r\n"
        );

        let result = decode_chunked_body(wire.as_bytes(), Some(&ctx), true).unwrap();
        assert_eq!(result.data, b"Hello");
        assert_eq!(result.trailers.len(), 1);
        assert_eq!(result.trailers[0].0, "x-amz-checksum-crc32");
        assert_eq!(result.trailers[0].1, "abcd1234");
    }

    #[test]
    fn decode_signed_with_bad_trailer_signature_rejected() {
        let chunk_data = b"Hello";
        let secret = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
        let date = "20130524";
        let region = "us-east-1";
        let service = "s3";
        let timestamp = "20130524T000000Z";
        let scope = format!("{date}/{region}/{service}/aws4_request");

        let signing_key = auth::sigv4::derive_signing_key(
            &auth::SecretKey::new(secret.to_string()),
            date,
            region,
            service,
        );
        let mut key_bytes = [0u8; 32];
        key_bytes.copy_from_slice(signing_key.as_ref());

        let seed_sig = "seed0000000000000000000000000000000000000000000000000000000000ab";

        let ctx = StreamingSigningContext {
            signing_key: key_bytes,
            seed_signature: seed_sig.to_string(),
            scope: scope.clone(),
            timestamp: timestamp.to_string(),
            access_key_id: "AKIDEXAMPLE".to_string(),
            seed_canonical_request:
                "PUT\\n/\\n\\nhost:h\\n\\nhost\\nSTREAMING-AWS4-HMAC-SHA256-PAYLOAD".to_string(),
        };

        let empty_hash = auth::canonical::sha256_hex(b"");
        let chunk_hash = auth::canonical::sha256_hex(chunk_data);
        let key = hmac::Key::new(hmac::HMAC_SHA256, &key_bytes);

        let sts = format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{timestamp}\n{scope}\n{seed_sig}\n{empty_hash}\n{chunk_hash}"
        );
        let chunk_sig = hex_encode(hmac::sign(&key, sts.as_bytes()).as_ref());

        let terminal_hash = auth::canonical::sha256_hex(b"");
        let sts_terminal = format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{timestamp}\n{scope}\n{chunk_sig}\n{empty_hash}\n{terminal_hash}"
        );
        let terminal_sig = hex_encode(hmac::sign(&key, sts_terminal.as_bytes()).as_ref());

        // Bad trailer signature.
        let bad_trailer_sig = "0".repeat(64);

        let wire = format!(
            "5;chunk-signature={chunk_sig}\r\nHello\r\n0;chunk-signature={terminal_sig}\r\nx-amz-checksum-crc32:abcd1234\r\nx-amz-trailer-signature:{bad_trailer_sig}\r\n\r\n"
        );

        let err = decode_chunked_body(wire.as_bytes(), Some(&ctx), true).unwrap_err();
        assert!(matches!(
            err,
            ServerError::Auth(auth::AuthError::SignatureMismatch { .. })
        ));
    }

    #[test]
    fn decode_malformed_trailer_line_rejected() {
        // A trailer line without ':' should be rejected.
        let wire = b"5\r\nhello\r\n0\r\nno-colon-here\r\n\r\n";
        let err = decode_chunked_body(wire, None, false).unwrap_err();
        assert!(matches!(err, ServerError::IncompleteBody));
    }

    #[test]
    fn decode_missing_terminal_crlf_rejected() {
        // Terminal chunk without the final \r\n terminator should be rejected.
        let wire = b"5\r\nhello\r\n0\r\n";
        let err = decode_chunked_body(wire, None, false).unwrap_err();
        assert!(matches!(err, ServerError::IncompleteBody));
    }

    // ── IncrementalChunkedDecoder tests ──────────────────────────────

    fn signed_chunk_fixture(chunk_data: &[u8]) -> (StreamingSigningContext, String, String) {
        let secret = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
        let date = "20130524";
        let region = "us-east-1";
        let service = "s3";
        let timestamp = "20130524T000000Z";
        let scope = format!("{date}/{region}/{service}/aws4_request");

        let signing_key = auth::sigv4::derive_signing_key(
            &auth::SecretKey::new(secret.to_string()),
            date,
            region,
            service,
        );
        let mut key_bytes = [0u8; 32];
        key_bytes.copy_from_slice(signing_key.as_ref());

        let seed_sig = "seed0000000000000000000000000000000000000000000000000000000000ab";
        let ctx = StreamingSigningContext {
            signing_key: key_bytes,
            seed_signature: seed_sig.to_string(),
            scope: scope.clone(),
            timestamp: timestamp.to_string(),
            access_key_id: "AKIDEXAMPLE".to_string(),
            seed_canonical_request:
                "PUT\\n/\\n\\nhost:h\\n\\nhost\\nSTREAMING-AWS4-HMAC-SHA256-PAYLOAD".to_string(),
        };

        let empty_hash = auth::canonical::sha256_hex(b"");
        let chunk_hash = auth::canonical::sha256_hex(chunk_data);
        let key = hmac::Key::new(hmac::HMAC_SHA256, &key_bytes);
        let sts = format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{timestamp}\n{scope}\n{seed_sig}\n{empty_hash}\n{chunk_hash}"
        );
        let chunk_sig = hex_encode(hmac::sign(&key, sts.as_bytes()).as_ref());

        let sts_terminal = format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{timestamp}\n{scope}\n{chunk_sig}\n{empty_hash}\n{empty_hash}"
        );
        let terminal_sig = hex_encode(hmac::sign(&key, sts_terminal.as_bytes()).as_ref());

        (ctx, chunk_sig, terminal_sig)
    }

    #[test]
    fn incremental_signature_failure_is_terminal() {
        let (ctx, _, _) = signed_chunk_fixture(b"x");
        let mut decoder = IncrementalChunkedDecoder::new(Some(ctx), false);
        let wire = format!("1;chunk-signature={}\r\nx", "0".repeat(64));
        assert!(matches!(
            decoder.feed(wire.as_bytes()),
            Err(ServerError::Auth(auth::AuthError::SignatureMismatch { .. }))
        ));
        for wire in [b"\r\n".as_slice(), b"", b"0\r\n\r\n"] {
            assert!(decoder.feed(wire).is_err());
            assert!(!decoder.is_done());
        }
    }

    #[test]
    fn incremental_malformed_input_failure_is_terminal() {
        for wire in [
            b"invalid\r\n".as_slice(),
            b"1\r\nx!",
            b"0\r\nbad-trailer\r\n",
        ] {
            let mut decoder = IncrementalChunkedDecoder::new(None, false);
            assert!(decoder.feed(wire).is_err());
            for subsequent in [b"".as_slice(), b"1\r\nx\r\n0\r\n\r\n"] {
                assert!(decoder.feed(subsequent).is_err());
                assert!(!decoder.is_done());
            }
        }
    }

    #[test]
    fn incremental_single_feed() {
        let mut dec = IncrementalChunkedDecoder::new(None, false);
        let wire = b"5\r\nhello\r\n0\r\n\r\n";
        let payload = dec.feed(wire).unwrap();
        assert_eq!(payload, b"hello");
        assert!(dec.is_done());
        assert!(dec.into_trailers().is_empty());
    }

    #[test]
    fn incremental_byte_at_a_time() {
        let mut dec = IncrementalChunkedDecoder::new(None, false);
        let wire = b"5\r\nhello\r\n0\r\n\r\n";
        let mut all_payload = Vec::new();
        for &b in wire {
            let chunk = dec.feed(&[b]).unwrap();
            all_payload.extend_from_slice(&chunk);
        }
        assert_eq!(all_payload, b"hello");
        assert!(dec.is_done());
    }

    #[test]
    fn incremental_with_trailers() {
        let mut dec = IncrementalChunkedDecoder::new(None, true);
        let wire = b"5\r\nhello\r\n0\r\nx-amz-checksum-crc32:abcd1234\r\n\r\n";
        let payload = dec.feed(wire).unwrap();
        assert_eq!(payload, b"hello");
        assert!(dec.is_done());
        let trailers = dec.into_trailers();
        assert_eq!(trailers.len(), 1);
        assert_eq!(trailers[0].0, "x-amz-checksum-crc32");
        assert_eq!(trailers[0].1, "abcd1234");
    }

    #[test]
    fn incremental_split_across_chunks() {
        let mut dec = IncrementalChunkedDecoder::new(None, false);
        // Feed header + partial data
        let payload1 = dec.feed(b"5\r\nhel").unwrap();
        assert_eq!(payload1, b"hel");
        // Feed rest of data + terminal
        let payload2 = dec.feed(b"lo\r\n0\r\n\r\n").unwrap();
        assert_eq!(payload2, b"lo");
        assert!(dec.is_done());
    }

    #[test]
    fn incremental_multiple_chunks() {
        let mut dec = IncrementalChunkedDecoder::new(None, false);
        // Two chunks: 8192-byte chunk + 4-byte chunk
        let chunk1 = vec![b'A'; 8192];
        let mut wire = Vec::new();
        wire.extend_from_slice(format!("{:x}\r\n", chunk1.len()).as_bytes());
        wire.extend_from_slice(&chunk1);
        wire.extend_from_slice(b"\r\n4\r\ntail\r\n0\r\n\r\n");

        let payload = dec.feed(&wire).unwrap();
        let mut expected = chunk1;
        expected.extend_from_slice(b"tail");
        assert_eq!(payload, expected);
        assert!(dec.is_done());
    }

    #[test]
    fn incremental_small_non_final_chunk_rejected() {
        let mut dec = IncrementalChunkedDecoder::new(None, false);
        let wire = b"5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n";
        let err = dec.feed(wire).unwrap_err();
        assert!(matches!(err, ServerError::InvalidChunkSize { .. }));
    }

    #[test]
    fn incremental_overrun_waits_for_complete_body() {
        let mut dec = IncrementalChunkedDecoder::new_with_expected_len(None, false, Some(4));
        assert!(dec.feed_scoped(b"5\r\n").unwrap().is_empty());
        let err = dec.feed_scoped(b"hello\r\n0\r\n\r\n").unwrap_err();
        let ChunkedDecodeFailure::Overrun(evidence) = err else {
            panic!("expected decoder-owned overrun evidence: {err:?}");
        };
        assert_eq!(evidence.counts(), (4, 5));
        assert!(!dec.is_done());
    }

    #[test]
    fn incremental_chunk_header_line_too_long_rejected() {
        let mut dec = IncrementalChunkedDecoder::new(None, false);
        let line = vec![b'a'; MAX_CHUNKED_LINE_BYTES + 1];
        let err = dec.feed(&line).unwrap_err();
        assert!(matches!(err, ServerError::MalformedChunkedBody { .. }));
    }

    #[test]
    fn crlf_line_limit_is_independent_of_feed_boundaries() {
        for length in [16_384, 16_385, MAX_CHUNKED_LINE_BYTES] {
            let mut complete = vec![b'0'; length];
            complete.extend_from_slice(b"\r\n");
            let mut pending = Vec::new();
            let mut wire = complete.as_slice();
            assert_eq!(
                read_crlf_line(&mut pending, &mut wire).unwrap(),
                Some(vec![b'0'; length])
            );
            assert!(wire.is_empty());

            let mut pending = Vec::new();
            let mut line = &complete[..length];
            assert_eq!(read_crlf_line(&mut pending, &mut line).unwrap(), None);
            let mut cr = b"\r".as_slice();
            assert_eq!(read_crlf_line(&mut pending, &mut cr).unwrap(), None);
            let mut empty = b"".as_slice();
            assert_eq!(read_crlf_line(&mut pending, &mut empty).unwrap(), None);
            let mut lf = b"\n".as_slice();
            assert_eq!(
                read_crlf_line(&mut pending, &mut lf).unwrap(),
                Some(vec![b'0'; length])
            );
            assert!(lf.is_empty());
        }

        for split_crlf in [false, true] {
            let mut pending = Vec::new();
            let mut too_long = vec![b'0'; MAX_CHUNKED_LINE_BYTES + 1];
            if !split_crlf {
                too_long.extend_from_slice(b"\r\n");
            }
            let mut wire = too_long.as_slice();
            assert!(read_crlf_line(&mut pending, &mut wire).is_err());
        }
    }

    #[test]
    fn crlf_line_accumulates_small_feeds_without_losing_following_wire() {
        let content = vec![b'0'; MAX_CHUNKED_LINE_BYTES];
        let mut pending = Vec::new();
        for fragment in content.chunks(1024) {
            let mut wire = fragment;
            assert_eq!(read_crlf_line(&mut pending, &mut wire).unwrap(), None);
            assert!(wire.is_empty());
        }
        let mut wire = b"\r\nnext".as_slice();
        assert_eq!(
            read_crlf_line(&mut pending, &mut wire).unwrap(),
            Some(content)
        );
        assert_eq!(wire, b"next");
        assert!(pending.is_empty());

        let mut pending = b"first\r".to_vec();
        let mut wire = b"x\r\nsecond".as_slice();
        assert_eq!(
            read_crlf_line(&mut pending, &mut wire).unwrap(),
            Some(b"first\rx".to_vec())
        );
        assert_eq!(wire, b"second");
    }

    #[test]
    fn incremental_trailer_line_too_long_rejected() {
        let mut dec = IncrementalChunkedDecoder::new(None, true);
        assert!(dec.feed(b"0\r\n").unwrap().is_empty());
        let line = vec![b'a'; MAX_CHUNKED_LINE_BYTES + 1];
        let err = dec.feed(&line).unwrap_err();
        assert!(matches!(err, ServerError::MalformedChunkedBody { .. }));
    }

    #[test]
    fn incremental_too_many_complete_trailers_rejected() {
        let mut dec = IncrementalChunkedDecoder::new(None, true);
        assert!(dec.feed(b"0\r\n").unwrap().is_empty());

        let mut trailers = Vec::new();
        for index in 0..=MAX_CHUNKED_TRAILER_COUNT {
            trailers.extend_from_slice(format!("x-test-{index}: value\r\n").as_bytes());
        }
        let err = dec.feed(&trailers).unwrap_err();
        assert!(matches!(err, ServerError::MalformedChunkedBody { .. }));
    }

    #[test]
    fn incremental_total_trailer_bytes_too_large_rejected() {
        let mut dec = IncrementalChunkedDecoder::new(None, true);
        assert!(dec.feed(b"0\r\n").unwrap().is_empty());

        let value = "a".repeat(1024);
        let mut trailers = Vec::new();
        for index in 0..MAX_CHUNKED_TRAILER_COUNT {
            trailers.extend_from_slice(format!("x-test-{index}: {value}\r\n").as_bytes());
            if trailers.len() > MAX_CHUNKED_TRAILER_BYTES {
                break;
            }
        }
        let err = dec.feed(&trailers).unwrap_err();
        assert!(matches!(err, ServerError::MalformedChunkedBody { .. }));
    }

    #[test]
    fn incremental_terminal_before_expected_decoded_length_rejected() {
        let mut dec = IncrementalChunkedDecoder::new_with_expected_len(None, false, Some(5));
        let ChunkedDecodeFailure::Shortfall(evidence) = dec.feed_scoped(b"0\r\n\r\n").unwrap_err()
        else {
            panic!("expected a decoded shortfall");
        };
        assert_eq!(evidence.counts(), (5, 0));
    }

    #[test]
    fn incremental_terminal_reports_decoded_bytes_across_feeds() {
        let mut dec = IncrementalChunkedDecoder::new_with_expected_len(None, false, Some(5));
        assert_eq!(dec.feed(b"3\r\nab").unwrap(), b"ab");
        assert_eq!(dec.feed(b"c\r\n").unwrap(), b"c");
        let ChunkedDecodeFailure::Shortfall(evidence) = dec.feed_scoped(b"0\r\n\r\n").unwrap_err()
        else {
            panic!("expected a decoded shortfall");
        };
        assert_eq!(evidence.counts(), (5, 3));
    }

    #[test]
    fn incremental_expected_decoded_length_allows_exact_body() {
        let mut dec = IncrementalChunkedDecoder::new_with_expected_len(None, false, Some(5));
        let payload = dec.feed(b"5\r\nhello\r\n0\r\n\r\n").unwrap();
        assert_eq!(payload, b"hello");
        assert!(dec.is_done());
    }

    #[test]
    fn incremental_signed_verification() {
        let chunk_data = b"Hello";
        let (ctx, chunk_sig, terminal_sig) = signed_chunk_fixture(chunk_data);

        let wire = format!(
            "5;chunk-signature={chunk_sig}\r\nHello\r\n0;chunk-signature={terminal_sig}\r\n\r\n"
        );

        let mut dec = IncrementalChunkedDecoder::new(Some(ctx), false);
        let payload = dec.feed(wire.as_bytes()).unwrap();
        assert_eq!(payload, b"Hello");
        assert!(dec.is_done());
    }

    #[test]
    fn incremental_signed_terminal_header_accepts_split_crlf_at_limit() {
        for length in [16_384, 16_385, MAX_CHUNKED_LINE_BYTES] {
            let (ctx, chunk_sig, terminal_sig) = signed_chunk_fixture(b"abc");
            let mut dec = IncrementalChunkedDecoder::new(Some(ctx), false);
            let data = format!("3;chunk-signature={chunk_sig}\r\nabc\r\n");
            assert_eq!(dec.feed(data.as_bytes()).unwrap(), b"abc");

            let suffix = format!(";chunk-signature={terminal_sig}");
            let mut terminal = vec![b'0'; length - suffix.len()];
            terminal.extend_from_slice(suffix.as_bytes());
            assert!(dec.feed(&terminal).unwrap().is_empty());
            assert!(dec.feed(b"\r").unwrap().is_empty());
            assert!(dec.feed(b"").unwrap().is_empty());
            assert!(dec.feed(b"\n\r\n").unwrap().is_empty());
            assert!(dec.is_done(), "line length {length}");
        }
    }

    #[test]
    fn incremental_large_signed_chunk_emits_bounded_payload_without_buffering_it() {
        const DATA_LEN: usize = 2 * 1024 * 1024;
        const FEED_BYTES: usize = 64 * 1024;

        let chunk_data = vec![b'L'; DATA_LEN];
        let (ctx, chunk_sig, terminal_sig) = signed_chunk_fixture(&chunk_data);
        let mut dec = IncrementalChunkedDecoder::new_with_expected_len(
            Some(ctx),
            false,
            Some(DATA_LEN as u64),
        );

        let header = format!("{DATA_LEN:x};chunk-signature={chunk_sig}\r\n");
        assert!(dec.feed(header.as_bytes()).unwrap().is_empty());
        assert!(dec.buf.is_empty());

        let mut emitted = 0;
        for piece in chunk_data.chunks(FEED_BYTES) {
            let payload = dec.feed(piece).unwrap();
            assert_eq!(payload, piece);
            assert!(payload.len() <= FEED_BYTES);
            assert!(
                dec.buf.is_empty(),
                "payload bytes must not accumulate in decoder parser storage"
            );
            emitted += payload.len();
        }
        assert_eq!(emitted, DATA_LEN);

        let terminal = format!("\r\n0;chunk-signature={terminal_sig}\r\n\r\n");
        assert!(dec.feed(terminal.as_bytes()).unwrap().is_empty());
        assert!(dec.is_done());
    }
}
