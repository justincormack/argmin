// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[cfg(feature = "get-transport-bench")]
mod get_cost;
mod lifetime;

fn signal() -> (Arc<CommitSignal>, mpsc::Receiver<()>) {
    let contract =
        crate::http::contracts::buffered::get_contract_for_test("", http::HeaderMap::new());
    let (tx, rx) = mpsc::channel();
    (CommitSignal::new(contract, tx), rx)
}

#[tokio::test]
async fn hyper_intake_id_is_added_across_split_writes_and_after_keepalive() {
    let (writer, mut reader) = tokio::io::duplex(1024);
    let registry = Arc::new(CommitRegistry::default());
    let mut io = HyperIntakeIdIo::new(
        TrackedIo::new(writer, Arc::clone(&registry)),
        Arc::clone(&registry),
    );

    registry.begin_request(false);
    io.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
        .await
        .unwrap();
    io.flush().await.unwrap();
    assert!(!registry.has_service_response());

    io.write_all(b"HTTP/1.1 4").await.unwrap();
    io.write_all(b"00 Bad Request\r\ncontent-length: 0\r\n")
        .await
        .unwrap();
    io.write_all(b"\r\n").await.unwrap();
    io.shutdown().await.unwrap();
    let mut output = Vec::new();
    reader.read_to_end(&mut output).await.unwrap();
    let text = String::from_utf8(output).unwrap();
    assert!(text.starts_with("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\nHTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\n"), "{text}");
    let id = text
        .lines()
        .find_map(|line| line.strip_prefix("x-amz-request-id: "))
        .unwrap();
    assert_eq!(id.trim_end_matches('\r').len(), 16, "{text}");
}

#[test]
fn informational_response_survives_every_split_across_registration() {
    const INFO: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\n";
    const FINAL: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n";
    for split in 0..=INFO.len() {
        let registry = CommitRegistry::default();
        registry.accepted(&INFO[..split]);
        let slot = registry.begin_request(false);
        let (signal, resume) = signal();
        slot.attach(Some(Arc::clone(&signal)));
        registry.accepted(&INFO[split..]);
        assert!(!signal.committed(), "informational split {split}");
        registry.accepted(&FINAL[..FINAL.len() - 1]);
        assert!(!signal.committed());
        registry.accepted(&FINAL[FINAL.len() - 1..]);
        assert!(signal.committed());
        assert_eq!(resume.try_recv(), Err(mpsc::TryRecvError::Empty));
        registry.flushed(); // Headers alone must not resume the read worker.
        assert_eq!(resume.try_recv(), Err(mpsc::TryRecvError::Empty));
        registry.accepted(b"p");
        assert_eq!(resume.try_recv(), Err(mpsc::TryRecvError::Empty));
        registry.flushed();
        assert_eq!(resume.try_recv(), Ok(()));
    }
}

#[test]
fn pipelined_response_owners_skip_chunk_data_trailers_head_and_304() {
    let registry = CommitRegistry::default();
    let first = registry.begin_request(false);
    let (first_signal, first_resume) = signal();
    first.attach(Some(Arc::clone(&first_signal)));
    let head = registry.begin_request(true);
    let not_modified = registry.begin_request(false);
    let last = registry.begin_request(false);
    let (last_signal, last_resume) = signal();
    last.attach(Some(Arc::clone(&last_signal)));

    // A previous body can contain complete, convincing HTTP header blocks.
    // Queuing another response must not make those bytes a commitment proof.
    let fake_headers = b"HTTP/1.1 200 OK\r\n\r\n";
    let mut first_wire = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nX-Long: ".to_vec();
    first_wire.extend(std::iter::repeat_n(b'x', 2048));
    first_wire.extend_from_slice(b"\r\n\r\n");
    first_wire
        .extend_from_slice(format!("{:x};ignored=extension\r\n", fake_headers.len()).as_bytes());
    first_wire.extend_from_slice(fake_headers);
    first_wire.extend_from_slice(b"\r\n0\r\nX-Trailer: HTTP/1.1 200 OK\r\n\r\n");
    for byte in first_wire {
        registry.accepted(&[byte]);
    }
    assert!(first_signal.committed());
    assert!(!last_signal.committed());
    registry.flushed();
    assert_eq!(first_resume.try_recv(), Ok(()));

    registry.accepted(b"HTTP/1.1 200 OK\r\nContent-Length: 999999\r\n\r\n");
    assert!(head.state.lock().unwrap().committed);
    assert!(!last_signal.committed());
    registry.accepted(b"HTTP/1.1 304 Not Modified\r\nContent-Length: 999999\r\n\r\n");
    assert!(not_modified.state.lock().unwrap().committed);
    assert!(!last_signal.committed());
    registry.accepted(b"HTTP/1.1 206 Partial Content\r\nContent-Length: 1\r\n\r\n");
    assert!(last_signal.committed());
    assert_eq!(last_resume.try_recv(), Err(mpsc::TryRecvError::Empty));
    registry.accepted(b"p");
    registry.flushed();
    assert_eq!(last_resume.try_recv(), Ok(()));
    assert!(registry.0.lock().unwrap().responses.is_empty());
}

#[derive(Default)]
struct PartialIo {
    limit: usize,
    write_pending: bool,
    flush_pending: bool,
    accepted: Vec<u8>,
}

impl AsyncRead for PartialIo {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for PartialIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.write_pending {
            return Poll::Pending;
        }
        let count = bytes.len().min(self.limit);
        self.accepted.extend_from_slice(&bytes[..count]);
        Poll::Ready(Ok(count))
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        if self.write_pending {
            return Poll::Pending;
        }
        let mut left = self.limit;
        for buf in bufs {
            let count = left.min(buf.len());
            self.accepted.extend_from_slice(&buf[..count]);
            left -= count;
        }
        Poll::Ready(Ok(self.limit - left))
    }
    fn is_write_vectored(&self) -> bool {
        true
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.flush_pending {
            Poll::Pending
        } else {
            Poll::Ready(Ok(()))
        }
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[test]
fn vectored_partial_writes_and_flush_backpressure_do_not_resume_early() {
    const HEADER: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n";
    let registry = Arc::new(CommitRegistry::default());
    let slot = registry.begin_request(false);
    let (signal, resume) = signal();
    slot.attach(Some(Arc::clone(&signal)));
    let mut io = TrackedIo::new(
        PartialIo {
            limit: HEADER.len() - 1,
            ..PartialIo::default()
        },
        registry,
    );
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let bufs = [
        io::IoSlice::new(&HEADER[..10]),
        io::IoSlice::new(&HEADER[10..]),
        io::IoSlice::new(b"p"),
    ];
    assert!(
        matches!(Pin::new(&mut io).poll_write_vectored(&mut cx, &bufs), Poll::Ready(Ok(n)) if n == HEADER.len() - 1)
    );
    assert!(!signal.committed());
    io.inner.write_pending = true;
    assert!(Pin::new(&mut io).poll_write(&mut cx, b"\np").is_pending());
    assert!(!signal.committed());
    io.inner.write_pending = false;
    io.inner.limit = 1;
    assert!(matches!(
        Pin::new(&mut io).poll_write(&mut cx, b"\np"),
        Poll::Ready(Ok(1))
    ));
    assert!(signal.committed());
    assert_eq!(resume.try_recv(), Err(mpsc::TryRecvError::Empty));
    assert!(matches!(
        Pin::new(&mut io).poll_write(&mut cx, b"p"),
        Poll::Ready(Ok(1))
    ));
    io.inner.flush_pending = true;
    assert!(Pin::new(&mut io).poll_flush(&mut cx).is_pending());
    assert_eq!(resume.try_recv(), Err(mpsc::TryRecvError::Empty));
    io.inner.flush_pending = false;
    assert!(matches!(
        Pin::new(&mut io).poll_flush(&mut cx),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(resume.try_recv(), Ok(()));
    assert_eq!(&io.inner.accepted, &[HEADER, b"p"].concat());
}

#[test]
fn cancellation_before_or_after_attachment_disconnects_the_worker() {
    for attach_before_cancel in [false, true] {
        let registry = Arc::new(CommitRegistry::default());
        let slot = registry.begin_request(false);
        let (signal, resume) = signal();
        let io = TrackedIo::new(PartialIo::default(), registry);
        if attach_before_cancel {
            slot.attach(Some(Arc::clone(&signal)));
        }
        drop(io);
        if !attach_before_cancel {
            slot.attach(Some(Arc::clone(&signal)));
        }
        assert!(!signal.committed());
        assert_eq!(resume.try_recv(), Err(mpsc::TryRecvError::Disconnected));
    }
}

#[tokio::test]
async fn commitment_and_payload_flush_are_observed_above_real_tls() {
    use tokio_rustls::rustls::{
        self,
        pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer, ServerName},
    };
    const CERT: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../s3-tests/testdata/localhost-cert.pem"
    ));
    const KEY: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../s3-tests/testdata/localhost-key.pem"
    ));
    const CA: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../s3-tests/testdata/ca-cert.pem"
    ));
    let provider = tls_provider::configured_provider();
    let server_config = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            CertificateDer::pem_slice_iter(CERT)
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            PrivateKeyDer::from_pem_slice(KEY).unwrap(),
        )
        .unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(CA).unwrap())
        .unwrap();
    let client_config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let (server, client) = tokio::io::duplex(64 * 1024);
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_config));
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client_config));
    let (server, client) = tokio::join!(
        acceptor.accept(server),
        connector.connect(ServerName::try_from("localhost").unwrap(), client)
    );
    let mut client = client.unwrap();
    let registry = Arc::new(CommitRegistry::default());
    let slot = registry.begin_request(false);
    let (signal, resume) = signal();
    slot.attach(Some(Arc::clone(&signal)));
    let mut server = TrackedIo::new(server.unwrap(), registry);
    const WIRE: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\np";
    server.write_all(&WIRE[..15]).await.unwrap();
    assert!(!signal.committed());
    server.write_all(&WIRE[15..]).await.unwrap();
    assert!(signal.committed());
    assert_eq!(resume.try_recv(), Err(mpsc::TryRecvError::Empty));
    server.flush().await.unwrap();
    assert_eq!(resume.try_recv(), Ok(()));
    let mut received = vec![0; WIRE.len()];
    client.read_exact(&mut received).await.unwrap();
    assert_eq!(received, WIRE);
}
