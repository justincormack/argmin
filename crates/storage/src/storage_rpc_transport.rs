// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use rustls::pki_types::ServerName;
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;

use crate::deadline_io::{connect_unix_stream_until, DeadlineStream};
use crate::internal_tls_protocol::InternalTlsProtocol;

pub(crate) const STORAGE_RPC_TLS_ALPN: &[u8] = InternalTlsProtocol::StorageRpc.alpn();
const STORAGE_RPC_CLIENT_POOL_MAX_CONNECTIONS_PER_ENDPOINT: usize = 8;
const STORAGE_RPC_CLIENT_SESSION_POOL_MAX_IDLE_PER_ENDPOINT: usize = 16;

pub trait StorageRpcStream: Read + Write + Send {
    fn set_operation_deadline(&mut self, deadline: Instant) -> io::Result<()>;
    fn shutdown(&self, how: std::net::Shutdown) -> io::Result<()>;
}

pub type BoxStorageRpcStream = Box<dyn StorageRpcStream>;

#[derive(Debug)]
pub(crate) enum StorageRpcEndpointConnectFailure {
    Transport(io::Error),
    Internal(io::Error),
}

impl StorageRpcEndpointConnectFailure {
    fn transport(error: io::Error) -> Self {
        Self::Transport(error)
    }

    fn internal(error: io::Error) -> Self {
        Self::Internal(error)
    }

    fn classify_endpoint_io(error: io::Error) -> Self {
        match error.kind() {
            io::ErrorKind::NotFound
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::NotConnected
            | io::ErrorKind::AddrNotAvailable
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkUnreachable
            | io::ErrorKind::NetworkDown
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::TimedOut
            | io::ErrorKind::UnexpectedEof => Self::Transport(error),
            _ => Self::Internal(error),
        }
    }

    fn classify_connect_io(error: io::Error) -> Self {
        Self::Transport(error)
    }

    #[cfg(test)]
    fn into_io_error(self) -> io::Error {
        match self {
            Self::Transport(error) | Self::Internal(error) => error,
        }
    }
}

#[derive(Clone)]
pub struct StorageRpcClientEndpoint {
    inner: StorageRpcClientEndpointInner,
}

#[derive(Clone)]
enum StorageRpcClientEndpointInner {
    Unix {
        socket_path: PathBuf,
        request_pool: Arc<StorageRpcClientConnectionPool>,
        session_pool: Arc<StorageRpcClientConnectionPool>,
    },
    #[cfg(test)]
    TestUnpooledUnix { socket_path: PathBuf },
    Tcp {
        advertised_endpoint: String,
        addresses: Vec<SocketAddr>,
        server_name: String,
        tls_client_config: Arc<rustls::ClientConfig>,
        request_pool: Arc<StorageRpcClientConnectionPool>,
        session_pool: Arc<StorageRpcClientConnectionPool>,
    },
}

struct StorageRpcClientConnectionPool {
    state: Mutex<StorageRpcClientConnectionPoolState>,
    available: Condvar,
    max_idle: usize,
}

#[derive(Default)]
struct StorageRpcClientConnectionPoolState {
    open: usize,
    idle: Vec<IdleStorageRpcConnection>,
}

struct IdleStorageRpcConnection {
    stream: BoxStorageRpcStream,
    idle_since: Instant,
}

pub(crate) struct StorageRpcRequestConnection {
    stream: Option<BoxStorageRpcStream>,
    pool: Option<Arc<StorageRpcClientConnectionPool>>,
    reusable: bool,
}

pub(crate) enum StorageRpcEndpointAuthorityIdentity<'a> {
    Unix(&'a Path),
    Tcp(&'a str),
}

impl StorageRpcClientEndpoint {
    #[must_use]
    pub fn unix(socket_path: impl Into<PathBuf>) -> Self {
        Self {
            inner: StorageRpcClientEndpointInner::Unix {
                socket_path: socket_path.into(),
                request_pool: Arc::new(StorageRpcClientConnectionPool::new(
                    STORAGE_RPC_CLIENT_POOL_MAX_CONNECTIONS_PER_ENDPOINT,
                )),
                session_pool: Arc::new(StorageRpcClientConnectionPool::new(
                    STORAGE_RPC_CLIENT_SESSION_POOL_MAX_IDLE_PER_ENDPOINT,
                )),
            },
        }
    }

    #[cfg(test)]
    pub(crate) fn unpooled_unix_for_test(socket_path: impl Into<PathBuf>) -> Self {
        Self {
            inner: StorageRpcClientEndpointInner::TestUnpooledUnix {
                socket_path: socket_path.into(),
            },
        }
    }

    pub fn tls_tcp(
        advertised_endpoint: impl Into<String>,
        addresses: Vec<SocketAddr>,
        server_name: impl Into<String>,
        trust_roots: Arc<rustls::RootCertStore>,
    ) -> io::Result<Self> {
        let tls_client_config = storage_rpc_tls_client_config(trust_roots)?;
        Self::tcp_with_config(
            advertised_endpoint,
            addresses,
            server_name,
            tls_client_config,
        )
    }

    pub(crate) fn tcp_with_config(
        advertised_endpoint: impl Into<String>,
        addresses: Vec<SocketAddr>,
        server_name: impl Into<String>,
        tls_client_config: Arc<rustls::ClientConfig>,
    ) -> io::Result<Self> {
        let advertised_endpoint = advertised_endpoint.into();
        if advertised_endpoint.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "storage RPC TCP advertised endpoint must not be empty",
            ));
        }
        if addresses.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "storage RPC TCP endpoint must have at least one resolved address",
            ));
        }
        let server_name = server_name.into();
        ServerName::try_from(server_name.clone()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "storage RPC TCP endpoint has an invalid TLS server name",
            )
        })?;
        if tls_client_config.alpn_protocols != [STORAGE_RPC_TLS_ALPN] {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "storage RPC TLS client must offer only the current storage RPC ALPN",
            ));
        }
        Ok(Self {
            inner: StorageRpcClientEndpointInner::Tcp {
                advertised_endpoint,
                addresses,
                server_name,
                tls_client_config,
                request_pool: Arc::new(StorageRpcClientConnectionPool::new(
                    STORAGE_RPC_CLIENT_POOL_MAX_CONNECTIONS_PER_ENDPOINT,
                )),
                session_pool: Arc::new(StorageRpcClientConnectionPool::new(
                    STORAGE_RPC_CLIENT_SESSION_POOL_MAX_IDLE_PER_ENDPOINT,
                )),
            },
        })
    }

    #[must_use]
    pub fn advertised_endpoint(&self) -> String {
        match &self.inner {
            StorageRpcClientEndpointInner::Unix { socket_path, .. } => {
                socket_path.to_string_lossy().into_owned()
            }
            #[cfg(test)]
            StorageRpcClientEndpointInner::TestUnpooledUnix { socket_path } => {
                socket_path.to_string_lossy().into_owned()
            }
            StorageRpcClientEndpointInner::Tcp {
                advertised_endpoint,
                ..
            } => advertised_endpoint.clone(),
        }
    }

    pub(crate) fn authority_identity(&self) -> StorageRpcEndpointAuthorityIdentity<'_> {
        match &self.inner {
            StorageRpcClientEndpointInner::Unix { socket_path, .. } => {
                StorageRpcEndpointAuthorityIdentity::Unix(socket_path.as_path())
            }
            #[cfg(test)]
            StorageRpcClientEndpointInner::TestUnpooledUnix { socket_path } => {
                StorageRpcEndpointAuthorityIdentity::Unix(socket_path.as_path())
            }
            StorageRpcClientEndpointInner::Tcp {
                advertised_endpoint,
                ..
            } => StorageRpcEndpointAuthorityIdentity::Tcp(advertised_endpoint),
        }
    }

    #[must_use]
    pub fn unix_socket_path(&self) -> Option<&Path> {
        match &self.inner {
            StorageRpcClientEndpointInner::Unix { socket_path, .. } => Some(socket_path),
            #[cfg(test)]
            StorageRpcClientEndpointInner::TestUnpooledUnix { socket_path } => Some(socket_path),
            StorageRpcClientEndpointInner::Tcp { .. } => None,
        }
    }

    #[must_use]
    pub fn is_tls_tcp(&self) -> bool {
        matches!(&self.inner, StorageRpcClientEndpointInner::Tcp { .. })
    }

    pub(crate) fn connect_classified(
        &self,
        deadline: Instant,
    ) -> Result<BoxStorageRpcStream, StorageRpcEndpointConnectFailure> {
        match &self.inner {
            StorageRpcClientEndpointInner::Unix { socket_path, .. } => {
                let stream = connect_unix_stream_until(
                    socket_path,
                    deadline,
                    "storage RPC absolute operation deadline expired",
                )
                .map_err(StorageRpcEndpointConnectFailure::classify_endpoint_io)?;
                let stream = DeadlineStream::new(
                    stream,
                    deadline,
                    "storage RPC absolute operation deadline expired",
                )
                .map_err(StorageRpcEndpointConnectFailure::classify_endpoint_io)?;
                Ok(Box::new(stream))
            }
            #[cfg(test)]
            StorageRpcClientEndpointInner::TestUnpooledUnix { socket_path } => {
                let stream = connect_unix_stream_until(
                    socket_path,
                    deadline,
                    "storage RPC absolute operation deadline expired",
                )
                .map_err(StorageRpcEndpointConnectFailure::classify_endpoint_io)?;
                let stream = DeadlineStream::new(
                    stream,
                    deadline,
                    "storage RPC absolute operation deadline expired",
                )
                .map_err(StorageRpcEndpointConnectFailure::classify_endpoint_io)?;
                Ok(Box::new(stream))
            }
            StorageRpcClientEndpointInner::Tcp {
                addresses,
                server_name,
                tls_client_config,
                ..
            } => connect_tls_tcp(addresses, server_name, tls_client_config, deadline),
        }
    }

    #[cfg(test)]
    pub(crate) fn connect(&self, deadline: Instant) -> io::Result<BoxStorageRpcStream> {
        self.connect_classified(deadline)
            .map_err(StorageRpcEndpointConnectFailure::into_io_error)
    }

    pub(crate) fn connect_request(
        &self,
        deadline: Instant,
        io_timeout: Duration,
        max_connections: usize,
    ) -> Result<StorageRpcRequestConnection, StorageRpcEndpointConnectFailure> {
        match &self.inner {
            StorageRpcClientEndpointInner::Unix {
                socket_path,
                request_pool,
                ..
            } => request_pool.checkout(
                deadline,
                io_timeout,
                max_connections.clamp(1, STORAGE_RPC_CLIENT_POOL_MAX_CONNECTIONS_PER_ENDPOINT),
                || {
                    let stream = connect_unix_stream_until(
                        socket_path,
                        deadline,
                        "storage RPC absolute operation deadline expired",
                    )
                    .map_err(StorageRpcEndpointConnectFailure::classify_endpoint_io)?;
                    let stream = DeadlineStream::new(
                        stream,
                        deadline,
                        "storage RPC absolute operation deadline expired",
                    )
                    .map_err(StorageRpcEndpointConnectFailure::classify_endpoint_io)?;
                    Ok(Box::new(stream))
                },
            ),
            #[cfg(test)]
            StorageRpcClientEndpointInner::TestUnpooledUnix { .. } => self
                .connect_classified(deadline)
                .map(|stream| StorageRpcRequestConnection {
                    stream: Some(stream),
                    pool: None,
                    reusable: false,
                }),
            StorageRpcClientEndpointInner::Tcp {
                addresses,
                server_name,
                tls_client_config,
                request_pool,
                ..
            } => request_pool.checkout(
                deadline,
                io_timeout,
                max_connections.clamp(1, STORAGE_RPC_CLIENT_POOL_MAX_CONNECTIONS_PER_ENDPOINT),
                || connect_tls_tcp(addresses, server_name, tls_client_config, deadline),
            ),
        }
    }

    pub(crate) fn connect_session(
        &self,
        deadline: Instant,
        io_timeout: Duration,
        max_connections: usize,
    ) -> Result<StorageRpcRequestConnection, StorageRpcEndpointConnectFailure> {
        match &self.inner {
            StorageRpcClientEndpointInner::Unix {
                socket_path,
                session_pool,
                ..
            } => session_pool.checkout(deadline, io_timeout, max_connections.max(1), || {
                let stream = connect_unix_stream_until(
                    socket_path,
                    deadline,
                    "storage RPC absolute operation deadline expired",
                )
                .map_err(StorageRpcEndpointConnectFailure::classify_endpoint_io)?;
                let stream = DeadlineStream::new(
                    stream,
                    deadline,
                    "storage RPC absolute operation deadline expired",
                )
                .map_err(StorageRpcEndpointConnectFailure::classify_endpoint_io)?;
                Ok(Box::new(stream))
            }),
            #[cfg(test)]
            StorageRpcClientEndpointInner::TestUnpooledUnix { .. } => self
                .connect_classified(deadline)
                .map(|stream| StorageRpcRequestConnection {
                    stream: Some(stream),
                    pool: None,
                    reusable: false,
                }),
            StorageRpcClientEndpointInner::Tcp {
                addresses,
                server_name,
                tls_client_config,
                session_pool,
                ..
            } => session_pool.checkout(deadline, io_timeout, max_connections.max(1), || {
                connect_tls_tcp(addresses, server_name, tls_client_config, deadline)
            }),
        }
    }

    #[cfg(test)]
    pub(crate) fn idle_session_connection_count_for_test(&self) -> usize {
        match &self.inner {
            StorageRpcClientEndpointInner::Unix { session_pool, .. }
            | StorageRpcClientEndpointInner::Tcp { session_pool, .. } => session_pool
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .idle
                .len(),
            StorageRpcClientEndpointInner::TestUnpooledUnix { .. } => 0,
        }
    }
}

pub(crate) fn storage_rpc_tls_client_config(
    trust_roots: Arc<rustls::RootCertStore>,
) -> io::Result<Arc<rustls::ClientConfig>> {
    storage_rpc_tls_client_config_with_provider(trust_roots, tls_provider::configured_provider())
}

fn storage_rpc_tls_client_config_with_provider(
    trust_roots: Arc<rustls::RootCertStore>,
    provider: Arc<rustls::crypto::CryptoProvider>,
) -> io::Result<Arc<rustls::ClientConfig>> {
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "failed to select the storage RPC TLS protocol profile",
            )
        })?
        .with_root_certificates((*trust_roots).clone())
        .with_no_client_auth();
    config.alpn_protocols = vec![STORAGE_RPC_TLS_ALPN.to_vec()];
    Ok(Arc::new(config))
}

#[derive(Clone)]
struct StorageRpcSingleCertificateResolver {
    certified_key: Arc<CertifiedKey>,
}

impl fmt::Debug for StorageRpcSingleCertificateResolver {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StorageRpcSingleCertificateResolver")
            .field("certificate_count", &self.certified_key.cert.len())
            .field("private_key", &"<redacted>")
            .finish()
    }
}

impl ResolvesServerCert for StorageRpcSingleCertificateResolver {
    fn resolve(&self, _client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(Arc::clone(&self.certified_key))
    }
}

pub(crate) fn storage_rpc_tls_server_config(
    certified_key: Arc<CertifiedKey>,
) -> io::Result<Arc<rustls::ServerConfig>> {
    storage_rpc_tls_server_config_with_provider(certified_key, tls_provider::configured_provider())
}

fn storage_rpc_tls_server_config_with_provider(
    certified_key: Arc<CertifiedKey>,
    provider: Arc<rustls::crypto::CryptoProvider>,
) -> io::Result<Arc<rustls::ServerConfig>> {
    let resolver = StorageRpcSingleCertificateResolver { certified_key };
    let mut config = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "failed to select the storage RPC TLS protocol profile",
            )
        })?
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(resolver));
    config.alpn_protocols = vec![STORAGE_RPC_TLS_ALPN.to_vec()];
    Ok(Arc::new(config))
}

pub(crate) fn validate_storage_rpc_tls_server_config(
    config: &rustls::ServerConfig,
) -> io::Result<()> {
    if config.alpn_protocols != [STORAGE_RPC_TLS_ALPN] {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "storage RPC TLS server must offer only the current storage RPC ALPN",
        ));
    }
    Ok(())
}

impl StorageRpcClientConnectionPool {
    fn new(max_idle: usize) -> Self {
        Self {
            state: Mutex::new(StorageRpcClientConnectionPoolState::default()),
            available: Condvar::new(),
            max_idle,
        }
    }

    fn checkout(
        self: &Arc<Self>,
        deadline: Instant,
        io_timeout: Duration,
        configured_max_connections: usize,
        connect: impl FnOnce() -> Result<BoxStorageRpcStream, StorageRpcEndpointConnectFailure>,
    ) -> Result<StorageRpcRequestConnection, StorageRpcEndpointConnectFailure> {
        let max_connections = configured_max_connections.max(1);
        let max_idle_age = io_timeout / 2;
        let mut connect = Some(connect);

        loop {
            remaining(deadline).map_err(StorageRpcEndpointConnectFailure::transport)?;
            let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            let now = Instant::now();
            let idle_before = state.idle.len();
            state
                .idle
                .retain(|idle| now.duration_since(idle.idle_since) < max_idle_age);
            let expired = idle_before - state.idle.len();
            state.open = state
                .open
                .checked_sub(expired)
                .expect("storage RPC pool idle connection count exceeds open count");

            if let Some(mut idle) = state.idle.pop() {
                drop(state);
                if idle.stream.set_operation_deadline(deadline).is_ok() {
                    return Ok(StorageRpcRequestConnection {
                        stream: Some(idle.stream),
                        pool: Some(Arc::clone(self)),
                        reusable: false,
                    });
                }
                self.remove_open_connection();
                continue;
            }

            if state.open < max_connections {
                state.open += 1;
                drop(state);
                let result = connect
                    .take()
                    .expect("storage RPC pool starts at most one new connection")(
                );
                return match result {
                    Ok(stream) => Ok(StorageRpcRequestConnection {
                        stream: Some(stream),
                        pool: Some(Arc::clone(self)),
                        reusable: false,
                    }),
                    Err(error) => {
                        self.remove_open_connection();
                        Err(error)
                    }
                };
            }

            let wait = remaining(deadline).map_err(StorageRpcEndpointConnectFailure::transport)?;
            let (next_state, timeout) = self
                .available
                .wait_timeout(state, wait)
                .unwrap_or_else(|error| error.into_inner());
            drop(next_state);
            if timeout.timed_out() {
                return Err(StorageRpcEndpointConnectFailure::transport(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "storage RPC connection pool deadline expired",
                )));
            }
        }
    }

    fn remove_open_connection(&self) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        state.open = state
            .open
            .checked_sub(1)
            .expect("storage RPC pool connection release without checkout");
        self.available.notify_one();
    }

    fn return_connection(&self, stream: BoxStorageRpcStream) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        if state.idle.len() >= self.max_idle {
            state.open = state
                .open
                .checked_sub(1)
                .expect("storage RPC pool connection release without checkout");
            self.available.notify_one();
            return;
        }
        state.idle.push(IdleStorageRpcConnection {
            stream,
            idle_since: Instant::now(),
        });
        self.available.notify_one();
    }
}

impl StorageRpcRequestConnection {
    #[cfg(test)]
    pub(crate) fn unpooled_for_test(stream: BoxStorageRpcStream) -> Self {
        Self {
            stream: Some(stream),
            pool: None,
            reusable: false,
        }
    }

    pub(crate) fn stream_mut(&mut self) -> &mut BoxStorageRpcStream {
        self.stream
            .as_mut()
            .expect("storage RPC request connection retains its stream until drop")
    }

    pub(crate) fn mark_reusable(&mut self) {
        self.reusable = true;
    }
}

impl Drop for StorageRpcRequestConnection {
    fn drop(&mut self) {
        let Some(stream) = self.stream.take() else {
            return;
        };
        let Some(pool) = self.pool.as_ref() else {
            return;
        };
        if self.reusable {
            pool.return_connection(stream);
        } else {
            pool.remove_open_connection();
        }
    }
}

impl fmt::Debug for StorageRpcClientEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.inner {
            StorageRpcClientEndpointInner::Unix { socket_path, .. } => f
                .debug_struct("StorageRpcClientEndpoint::Unix")
                .field("socket_path", socket_path)
                .finish(),
            #[cfg(test)]
            StorageRpcClientEndpointInner::TestUnpooledUnix { socket_path } => f
                .debug_struct("StorageRpcClientEndpoint::TestUnpooledUnix")
                .field("socket_path", socket_path)
                .finish(),
            StorageRpcClientEndpointInner::Tcp {
                advertised_endpoint,
                addresses,
                server_name,
                ..
            } => f
                .debug_struct("StorageRpcClientEndpoint::Tcp")
                .field("advertised_endpoint", advertised_endpoint)
                .field("addresses", addresses)
                .field("server_name", server_name)
                .field("tls", &true)
                .finish(),
        }
    }
}

fn remaining(deadline: Instant) -> io::Result<Duration> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "storage RPC absolute operation deadline expired",
        ));
    }
    Ok(remaining)
}

impl StorageRpcStream for DeadlineStream<UnixStream> {
    fn set_operation_deadline(&mut self, deadline: Instant) -> io::Result<()> {
        self.set_deadline(deadline);
        Ok(())
    }

    fn shutdown(&self, how: std::net::Shutdown) -> io::Result<()> {
        self.get_ref().shutdown(how)
    }
}

struct DeadlineTlsTcpStream {
    stream: rustls::StreamOwned<rustls::ClientConnection, DeadlineStream<TcpStream>>,
}

struct DeadlineServerTlsTcpStream {
    stream: rustls::StreamOwned<rustls::ServerConnection, DeadlineStream<TcpStream>>,
}

impl Read for DeadlineServerTlsTcpStream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.stream.read(buffer)
    }
}

impl Write for DeadlineServerTlsTcpStream {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.stream.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

impl StorageRpcStream for DeadlineServerTlsTcpStream {
    fn set_operation_deadline(&mut self, deadline: Instant) -> io::Result<()> {
        self.stream.sock.set_deadline(deadline);
        Ok(())
    }

    fn shutdown(&self, how: std::net::Shutdown) -> io::Result<()> {
        self.stream.sock.get_ref().shutdown(how)
    }
}

impl Read for DeadlineTlsTcpStream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.stream.read(buffer)
    }
}

impl Write for DeadlineTlsTcpStream {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.stream.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

impl StorageRpcStream for DeadlineTlsTcpStream {
    fn set_operation_deadline(&mut self, deadline: Instant) -> io::Result<()> {
        self.stream.sock.set_deadline(deadline);
        Ok(())
    }

    fn shutdown(&self, how: std::net::Shutdown) -> io::Result<()> {
        self.stream.sock.get_ref().shutdown(how)
    }
}

fn connect_tls_tcp(
    addresses: &[SocketAddr],
    server_name: &str,
    tls_client_config: &Arc<rustls::ClientConfig>,
    deadline: Instant,
) -> Result<BoxStorageRpcStream, StorageRpcEndpointConnectFailure> {
    let mut last_error = None;
    let mut tcp_stream = None;
    for address in addresses {
        let remaining = remaining(deadline).map_err(StorageRpcEndpointConnectFailure::transport)?;
        match TcpStream::connect_timeout(address, remaining) {
            Ok(stream) => {
                tcp_stream = Some(stream);
                break;
            }
            Err(error) => last_error = Some(error),
        }
    }
    let tcp_stream = tcp_stream.ok_or_else(|| {
        StorageRpcEndpointConnectFailure::classify_connect_io(last_error.unwrap_or_else(|| {
            io::Error::new(
                io::ErrorKind::AddrNotAvailable,
                "storage RPC TCP endpoint has no usable address",
            )
        }))
    })?;
    tcp_stream
        .set_nodelay(true)
        .map_err(StorageRpcEndpointConnectFailure::classify_connect_io)?;
    let server_name = ServerName::try_from(server_name.to_string()).map_err(|_| {
        StorageRpcEndpointConnectFailure::internal(io::Error::new(
            io::ErrorKind::InvalidInput,
            "storage RPC TCP endpoint has an invalid TLS server name",
        ))
    })?;
    let connection = rustls::ClientConnection::new(Arc::clone(tls_client_config), server_name)
        .map_err(|error| {
            StorageRpcEndpointConnectFailure::internal(io::Error::new(
                io::ErrorKind::InvalidInput,
                error,
            ))
        })?;
    let socket = DeadlineStream::new(
        tcp_stream,
        deadline,
        "storage RPC absolute operation deadline expired",
    )
    .map_err(StorageRpcEndpointConnectFailure::classify_connect_io)?;
    let mut stream = DeadlineTlsTcpStream {
        stream: rustls::StreamOwned::new(connection, socket),
    };
    while stream.stream.conn.is_handshaking() {
        stream
            .stream
            .conn
            .complete_io(&mut stream.stream.sock)
            .map_err(StorageRpcEndpointConnectFailure::classify_endpoint_io)?;
    }
    if !InternalTlsProtocol::StorageRpc.is_negotiated(stream.stream.conn.alpn_protocol()) {
        return Err(StorageRpcEndpointConnectFailure::internal(io::Error::new(
            io::ErrorKind::InvalidData,
            "storage RPC TLS peer did not negotiate the required protocol profile",
        )));
    }
    Ok(Box::new(stream))
}

pub(crate) fn accepted_unix_stream(
    stream: UnixStream,
    deadline: Instant,
) -> io::Result<BoxStorageRpcStream> {
    let stream = DeadlineStream::new(
        stream,
        deadline,
        "storage RPC absolute operation deadline expired",
    )?;
    Ok(Box::new(stream))
}

pub(crate) fn accepted_tls_tcp_stream(
    stream: TcpStream,
    tls_server_config: Arc<rustls::ServerConfig>,
    deadline: Instant,
) -> io::Result<BoxStorageRpcStream> {
    validate_storage_rpc_tls_server_config(&tls_server_config)?;
    stream.set_nodelay(true)?;
    let connection = rustls::ServerConnection::new(tls_server_config)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    let socket = DeadlineStream::new(
        stream,
        deadline,
        "storage RPC absolute operation deadline expired",
    )?;
    let mut stream = DeadlineServerTlsTcpStream {
        stream: rustls::StreamOwned::new(connection, socket),
    };
    while stream.stream.conn.is_handshaking() {
        stream.stream.conn.complete_io(&mut stream.stream.sock)?;
    }
    if !InternalTlsProtocol::StorageRpc.is_negotiated(stream.stream.conn.alpn_protocol()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "storage RPC TLS client did not negotiate the required protocol profile",
        ));
    }
    Ok(Box::new(stream))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    use std::net::TcpListener;
    use std::os::unix::net::UnixListener;
    use std::thread;

    fn test_certificates() -> Vec<CertificateDer<'static>> {
        CertificateDer::pem_slice_iter(include_bytes!("../../s3-tests/testdata/localhost-cert.pem"))
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    }

    fn test_private_key() -> PrivateKeyDer<'static> {
        PrivateKeyDer::from_pem_slice(include_bytes!("../../s3-tests/testdata/localhost-key.pem"))
            .unwrap()
    }

    fn test_certified_key() -> Arc<CertifiedKey> {
        test_certified_key_with_provider(tls_provider::configured_provider())
    }

    fn test_certified_key_with_provider(
        provider: Arc<rustls::crypto::CryptoProvider>,
    ) -> Arc<CertifiedKey> {
        Arc::new(
            CertifiedKey::from_der(test_certificates(), test_private_key(), &provider).unwrap(),
        )
    }

    fn test_trust_roots() -> Arc<rustls::RootCertStore> {
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(
                CertificateDer::pem_slice_iter(include_bytes!(
                    "../../s3-tests/testdata/ca-cert.pem"
                ))
                .next()
                .unwrap()
                .unwrap(),
            )
            .unwrap();
        Arc::new(roots)
    }

    fn client_config(alpn: Vec<Vec<u8>>) -> Arc<rustls::ClientConfig> {
        let mut config =
            rustls::ClientConfig::builder_with_provider(tls_provider::configured_provider())
                .with_protocol_versions(&[&rustls::version::TLS13])
                .unwrap()
                .with_root_certificates(rustls::RootCertStore::empty())
                .with_no_client_auth();
        config.alpn_protocols = alpn;
        Arc::new(config)
    }

    #[test]
    fn tcp_endpoint_requires_exact_storage_rpc_alpn() {
        let error = StorageRpcClientEndpoint::tcp_with_config(
            "tcp://localhost:7701",
            vec!["127.0.0.1:7701".parse().unwrap()],
            "localhost",
            client_config(Vec::new()),
        )
        .unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("current storage RPC ALPN"));
    }

    #[test]
    fn tls_tcp_endpoint_constructs_the_storage_owned_profile() {
        let endpoint = StorageRpcClientEndpoint::tls_tcp(
            "tcp://localhost:7701",
            vec!["127.0.0.1:7701".parse().unwrap()],
            "localhost",
            Arc::new(rustls::RootCertStore::empty()),
        )
        .unwrap();

        let StorageRpcClientEndpointInner::Tcp {
            tls_client_config, ..
        } = &endpoint.inner
        else {
            panic!("TLS constructor returned a Unix endpoint");
        };
        assert_eq!(tls_client_config.alpn_protocols, [STORAGE_RPC_TLS_ALPN]);
        assert!(endpoint.is_tls_tcp());
    }

    #[test]
    fn storage_rpc_current_and_adjacent_alpn_profiles_are_negotiated_exactly() {
        let client = storage_rpc_tls_client_config(test_trust_roots()).unwrap();
        let server = storage_rpc_tls_server_config(test_certified_key()).unwrap();

        crate::internal_tls_protocol::assert_current_and_adjacent_profile_negotiation(
            InternalTlsProtocol::StorageRpc,
            client,
            server,
        );
    }

    #[test]
    fn storage_owned_client_profile_rejects_tls_1_2_only_server() {
        let mut server_config =
            rustls::ServerConfig::builder_with_provider(tls_provider::configured_provider())
                .with_protocol_versions(&[&rustls::version::TLS12])
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(test_certificates(), test_private_key())
                .unwrap();
        server_config.alpn_protocols = vec![STORAGE_RPC_TLS_ALPN.to_vec()];
        let server_config = Arc::new(server_config);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            accepted_tls_tcp_stream(
                stream,
                server_config,
                Instant::now() + Duration::from_secs(1),
            )
            .err()
            .expect("TLS 1.3 storage client must not negotiate with a TLS 1.2-only server")
        });
        let endpoint = StorageRpcClientEndpoint::tls_tcp(
            format!("tcp://localhost:{}", address.port()),
            vec![address],
            "localhost",
            test_trust_roots(),
        )
        .unwrap();

        let client_error = endpoint
            .connect_classified(Instant::now() + Duration::from_secs(1))
            .err()
            .expect("TLS 1.3 storage client must reject a TLS 1.2-only server");
        let server_error = server.join().unwrap();

        assert!(matches!(
            client_error,
            StorageRpcEndpointConnectFailure::Internal(_)
        ));
        assert_ne!(server_error.kind(), io::ErrorKind::TimedOut);
    }

    #[test]
    fn tcp_refusal_is_a_transport_connect_failure() {
        // Port zero cannot name a listening TCP endpoint, so this cannot race
        // an unrelated test that acquires a recently released ephemeral port.
        let address = SocketAddr::from(([127, 0, 0, 1], 0));
        let endpoint = StorageRpcClientEndpoint::tls_tcp(
            format!("tcp://localhost:{}", address.port()),
            vec![address],
            "localhost",
            test_trust_roots(),
        )
        .unwrap();

        let error = endpoint
            .connect_classified(Instant::now() + Duration::from_secs(1))
            .err()
            .expect("closed TCP endpoint must refuse the connection");

        assert!(matches!(
            error,
            StorageRpcEndpointConnectFailure::Transport(_)
        ));
    }

    #[test]
    fn tcp_network_reachability_errors_are_transport_connect_failures() {
        for kind in [
            io::ErrorKind::HostUnreachable,
            io::ErrorKind::NetworkUnreachable,
            io::ErrorKind::NetworkDown,
        ] {
            let error = StorageRpcEndpointConnectFailure::classify_connect_io(io::Error::new(
                kind,
                "injected TCP reachability failure",
            ));
            assert!(
                matches!(error, StorageRpcEndpointConnectFailure::Transport(_)),
                "TCP connect error {kind:?} must remain retryable"
            );
        }
    }

    #[test]
    fn tls_handshake_network_reachability_errors_are_transport_failures() {
        for kind in [
            io::ErrorKind::HostUnreachable,
            io::ErrorKind::NetworkUnreachable,
            io::ErrorKind::NetworkDown,
        ] {
            let error = StorageRpcEndpointConnectFailure::classify_endpoint_io(io::Error::new(
                kind,
                "injected TLS handshake reachability failure",
            ));
            assert!(
                matches!(error, StorageRpcEndpointConnectFailure::Transport(_)),
                "TLS handshake socket error {kind:?} must remain retryable"
            );
        }
    }

    #[test]
    fn storage_owned_server_profile_rejects_tls_1_2_only_client() {
        let server_config = storage_rpc_tls_server_config(test_certified_key()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            accepted_tls_tcp_stream(
                stream,
                server_config,
                Instant::now() + Duration::from_secs(1),
            )
            .err()
            .expect("TLS 1.3 storage server must not negotiate with a TLS 1.2-only client")
        });
        let mut client_config =
            rustls::ClientConfig::builder_with_provider(tls_provider::configured_provider())
                .with_protocol_versions(&[&rustls::version::TLS12])
                .unwrap()
                .with_root_certificates((*test_trust_roots()).clone())
                .with_no_client_auth();
        client_config.alpn_protocols = vec![STORAGE_RPC_TLS_ALPN.to_vec()];
        let endpoint = StorageRpcClientEndpoint::tcp_with_config(
            format!("tcp://localhost:{}", address.port()),
            vec![address],
            "localhost",
            Arc::new(client_config),
        )
        .unwrap();

        let client_error = endpoint
            .connect(Instant::now() + Duration::from_secs(1))
            .err()
            .expect("TLS 1.2-only client must reject the TLS 1.3 storage server");
        let server_error = server.join().unwrap();

        assert_ne!(client_error.kind(), io::ErrorKind::TimedOut);
        assert_ne!(server_error.kind(), io::ErrorKind::TimedOut);
    }

    fn negotiated_group(
        client_provider: Arc<rustls::crypto::CryptoProvider>,
        server_provider: Arc<rustls::crypto::CryptoProvider>,
    ) -> rustls::NamedGroup {
        let server_config = storage_rpc_tls_server_config_with_provider(
            test_certified_key_with_provider(Arc::clone(&server_provider)),
            server_provider,
        )
        .unwrap();
        let client_config =
            storage_rpc_tls_client_config_with_provider(test_trust_roots(), client_provider)
                .unwrap();
        let mut client = rustls::ClientConnection::new(
            client_config,
            ServerName::try_from("localhost").unwrap(),
        )
        .unwrap();
        let mut server = rustls::ServerConnection::new(server_config).unwrap();
        for _ in 0..8 {
            let mut flight = Vec::new();
            client.write_tls(&mut flight).unwrap();
            server.read_tls(&mut flight.as_slice()).unwrap();
            server.process_new_packets().unwrap();
            flight.clear();
            server.write_tls(&mut flight).unwrap();
            client.read_tls(&mut flight.as_slice()).unwrap();
            client.process_new_packets().unwrap();
            if !client.is_handshaking() && !server.is_handshaking() {
                let group = client.negotiated_key_exchange_group().unwrap().name();
                assert_eq!(
                    server.negotiated_key_exchange_group().unwrap().name(),
                    group
                );
                return group;
            }
        }
        panic!("TLS handshake did not complete");
    }

    #[test]
    fn selected_tls_provider_prefers_hybrid_post_quantum_when_available() {
        let provider = tls_provider::configured_provider();
        // Older OpenSSL runtimes filter out unavailable hybrid groups.
        let supports_hybrid = provider
            .kx_groups
            .iter()
            .any(|group| group.name() == rustls::NamedGroup::X25519MLKEM768);
        #[cfg(not(feature = "openssl"))]
        assert!(supports_hybrid, "AWS-LC must offer hybrid key exchange");
        let group = negotiated_group(Arc::clone(&provider), provider);
        if supports_hybrid {
            assert_eq!(group, rustls::NamedGroup::X25519MLKEM768);
        }
    }

    #[test]
    fn selected_tls_provider_interoperates_with_classical_only_peers() {
        let provider = tls_provider::configured_provider();
        let mut classical = (*provider).clone();
        classical
            .kx_groups
            .retain(|group| group.name() == rustls::NamedGroup::X25519);
        assert_eq!(classical.kx_groups.len(), 1);
        let classical = Arc::new(classical);
        assert_eq!(
            negotiated_group(Arc::clone(&provider), Arc::clone(&classical)),
            rustls::NamedGroup::X25519,
        );
        assert_eq!(
            negotiated_group(classical, provider),
            rustls::NamedGroup::X25519,
        );
    }

    #[cfg(feature = "openssl")]
    fn assert_tls_provider_interoperability(
        client_provider: Arc<rustls::crypto::CryptoProvider>,
        server_provider: Arc<rustls::crypto::CryptoProvider>,
    ) {
        let server_config = storage_rpc_tls_server_config_with_provider(
            test_certified_key_with_provider(Arc::clone(&server_provider)),
            server_provider,
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut stream = accepted_tls_tcp_stream(
                stream,
                server_config,
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap();
            let mut request = [0_u8; 4];
            stream.read_exact(&mut request).unwrap();
            assert_eq!(&request, b"ping");
            stream.write_all(b"pong").unwrap();
            stream.flush().unwrap();
        });
        let tls_client_config =
            storage_rpc_tls_client_config_with_provider(test_trust_roots(), client_provider)
                .unwrap();
        let endpoint = StorageRpcClientEndpoint::tcp_with_config(
            format!("tcp://localhost:{}", address.port()),
            vec![address],
            "localhost",
            tls_client_config,
        )
        .unwrap();
        let mut stream = endpoint
            .connect(Instant::now() + Duration::from_secs(5))
            .unwrap();
        stream.write_all(b"ping").unwrap();
        stream.flush().unwrap();
        let mut response = [0_u8; 4];
        stream.read_exact(&mut response).unwrap();
        assert_eq!(&response, b"pong");
        server.join().unwrap();
    }

    #[cfg(feature = "openssl")]
    #[test]
    fn openssl_and_aws_lc_tls_providers_interoperate_in_both_directions() {
        let openssl = tls_provider::configured_provider();
        if openssl
            .kx_groups
            .iter()
            .any(|group| group.name() == rustls::NamedGroup::X25519MLKEM768)
        {
            let aws_lc = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
            assert_eq!(
                negotiated_group(Arc::clone(&openssl), Arc::clone(&aws_lc)),
                rustls::NamedGroup::X25519MLKEM768,
            );
            assert_eq!(
                negotiated_group(aws_lc, openssl),
                rustls::NamedGroup::X25519MLKEM768,
            );
        }
        assert_tls_provider_interoperability(
            tls_provider::configured_provider(),
            Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        );
        assert_tls_provider_interoperability(
            Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
            tls_provider::configured_provider(),
        );
    }

    #[test]
    fn tcp_socket_deadline_is_not_extended_by_trickled_bytes() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let writer = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            for byte in [1_u8, 2, 3] {
                if stream.write_all(&[byte]).is_err() {
                    return;
                }
                thread::sleep(Duration::from_millis(40));
            }
        });
        let stream = TcpStream::connect(address).unwrap();
        let started = Instant::now();
        let mut stream = DeadlineStream::new(
            stream,
            started + Duration::from_millis(65),
            "test storage RPC deadline expired",
        )
        .unwrap();
        let mut bytes = [0_u8; 3];

        let error = stream.read_exact(&mut bytes).unwrap_err();

        assert!(matches!(
            error.kind(),
            io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
        ));
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "trickled bytes extended the absolute storage RPC deadline"
        );
        writer.join().unwrap();
    }

    #[test]
    fn unix_operation_deadlines_do_not_install_socket_timeouts() {
        let (server, _peer) = UnixStream::pair().unwrap();
        let observer = server.try_clone().unwrap();
        let mut stream =
            accepted_unix_stream(server, Instant::now() + Duration::from_secs(1)).unwrap();

        assert_eq!(observer.read_timeout().unwrap(), None);
        assert_eq!(observer.write_timeout().unwrap(), None);

        stream
            .set_operation_deadline(Instant::now() + Duration::from_secs(2))
            .unwrap();

        assert_eq!(observer.read_timeout().unwrap(), None);
        assert_eq!(observer.write_timeout().unwrap(), None);
    }

    #[test]
    fn unix_endpoint_does_not_connect_after_absolute_deadline() {
        let tmp = test_util::tempdir();
        let socket_path = tmp.path().join("storage.sock");
        let _listener = UnixListener::bind(&socket_path).unwrap();
        let endpoint = StorageRpcClientEndpoint::unix(socket_path);

        let error = endpoint
            .connect(Instant::now())
            .err()
            .expect("expired Unix connect must fail");

        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    }

    #[test]
    fn request_pool_reuses_only_successfully_completed_connections() {
        let pool = Arc::new(StorageRpcClientConnectionPool::new(1));
        let deadline = Instant::now() + Duration::from_secs(1);
        let (first_stream, _first_peer) = UnixStream::pair().unwrap();
        let mut first = pool
            .checkout(deadline, Duration::from_secs(1), 1, || {
                accepted_unix_stream(first_stream, deadline)
                    .map_err(StorageRpcEndpointConnectFailure::transport)
            })
            .unwrap();

        first.mark_reusable();
        drop(first);
        assert_eq!(pool.state.lock().unwrap().idle.len(), 1);

        let reused = pool
            .checkout(deadline, Duration::from_secs(1), 1, || {
                panic!("a completed request should reuse its pooled connection")
            })
            .unwrap();
        drop(reused);
        {
            let state = pool.state.lock().unwrap();
            assert_eq!(state.open, 0);
            assert!(state.idle.is_empty());
        }

        let (replacement_stream, _replacement_peer) = UnixStream::pair().unwrap();
        let replacement = pool
            .checkout(deadline, Duration::from_secs(1), 1, || {
                accepted_unix_stream(replacement_stream, deadline)
                    .map_err(StorageRpcEndpointConnectFailure::transport)
            })
            .unwrap();
        assert_eq!(pool.state.lock().unwrap().open, 1);
        drop(replacement);
        assert_eq!(pool.state.lock().unwrap().open, 0);
    }

    #[test]
    fn session_pool_bounds_idle_connections_below_its_active_limit() {
        let pool = Arc::new(StorageRpcClientConnectionPool::new(1));
        let deadline = Instant::now() + Duration::from_secs(1);
        let (first_stream, _first_peer) = UnixStream::pair().unwrap();
        let (second_stream, _second_peer) = UnixStream::pair().unwrap();
        let mut first = pool
            .checkout(deadline, Duration::from_secs(1), 2, || {
                accepted_unix_stream(first_stream, deadline)
                    .map_err(StorageRpcEndpointConnectFailure::transport)
            })
            .unwrap();
        let mut second = pool
            .checkout(deadline, Duration::from_secs(1), 2, || {
                accepted_unix_stream(second_stream, deadline)
                    .map_err(StorageRpcEndpointConnectFailure::transport)
            })
            .unwrap();

        first.mark_reusable();
        second.mark_reusable();
        drop(first);
        drop(second);

        let state = pool.state.lock().unwrap();
        assert_eq!(state.open, 1);
        assert_eq!(state.idle.len(), 1);
    }
}
