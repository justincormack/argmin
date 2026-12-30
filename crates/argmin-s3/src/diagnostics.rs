// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Local frontend diagnostics. These paths are never advertised to peers.

use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, Read};
use std::os::unix::fs::{FileExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use tokio::net::{UnixListener, UnixStream};

fn uid() -> u32 {
    // SAFETY: geteuid takes no arguments and has no preconditions.
    unsafe { libc::geteuid() }
}

pub(crate) fn owner_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".owner");
    name.into()
}

pub(crate) fn validate_path(path: &Path) -> Result<(), String> {
    let normalized: PathBuf = path.components().collect();
    if !path.is_absolute()
        || normalized.as_os_str() != path.as_os_str()
        || path.components().any(|c| matches!(c, Component::ParentDir))
        || path
            .as_os_str()
            .as_encoded_bytes()
            .iter()
            .any(u8::is_ascii_control)
        || std::os::unix::net::SocketAddr::from_pathname(path).is_err()
        || path.file_name().is_none()
    {
        return Err("diagnostics socket requires a canonical absolute Unix socket path".into());
    }
    Ok(())
}

pub(crate) fn validate_parent(path: &Path) -> Result<(), String> {
    validate_path(path)?;
    let parent = path.parent().expect("absolute file path");
    let mut dir = PathBuf::new();
    for component in parent.components() {
        dir.push(component);
        let m = fs::symlink_metadata(&dir)
            .map_err(|e| format!("cannot inspect diagnostics socket directory: {e}"))?;
        // A trusted sticky directory such as /tmp protects existing entries
        // owned by the service or root. The immediate parent is always private.
        if !m.is_dir()
            || (m.uid() != uid() && m.uid() != 0)
            || (m.mode() & 0o022 != 0 && m.mode() & 0o1000 == 0)
            || (dir == parent && (m.uid() != uid() || m.mode() & 0o7777 != 0o700))
        {
            return Err(
                "diagnostics socket requires a service-owned 0700 directory and trusted ancestors"
                    .into(),
            );
        }
    }
    Ok(())
}

fn identity(m: &Metadata) -> (u64, u64) {
    (m.dev(), m.ino())
}

fn record(m: &Metadata) -> String {
    format!("argmin-frontend-v1 {} {}\n", m.dev(), m.ino())
}

fn remove_matching(path: &Path, expected: (u64, u64)) {
    if fs::symlink_metadata(path).is_ok_and(|m| identity(&m) == expected) {
        let _ = fs::remove_file(path);
    }
}

/// Retain an exclusive lock for the listener's lifetime. After a crash,
/// only a matching private socket with a refused connection can be reclaimed.
pub(crate) struct BoundSocket {
    listener: UnixListener,
    path: PathBuf,
    socket_id: (u64, u64),
    owner: File,
}

impl Drop for BoundSocket {
    fn drop(&mut self) {
        if validate_parent(&self.path).is_ok() {
            remove_matching(&self.path, self.socket_id);
            if let Ok(m) = self.owner.metadata() {
                remove_matching(&owner_path(&self.path), identity(&m));
            }
        }
    }
}

impl BoundSocket {
    pub(crate) async fn bind(path: &Path) -> io::Result<Self> {
        validate_parent(path).map_err(io::Error::other)?;
        let marker = owner_path(path);
        let mut options = OpenOptions::new();
        options
            .read(true)
            .write(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        let (owner, fresh) = match options.create_new(true).open(&marker) {
            Ok(file) => (file, true),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                let m = fs::symlink_metadata(&marker)?;
                if !m.is_file() || m.nlink() != 1 || m.uid() != uid() || m.mode() & 0o7777 != 0o600
                {
                    return Err(io::Error::other("unsafe diagnostics ownership file"));
                }
                (options.create_new(false).open(&marker)?, false)
            }
            Err(e) => return Err(e),
        };
        if fresh {
            owner.set_permissions(fs::Permissions::from_mode(0o600))?;
        }
        owner.try_lock()?;
        let owner_id = identity(&owner.metadata()?);
        if identity(&fs::symlink_metadata(&marker)?) != owner_id {
            return Err(io::Error::other("diagnostics ownership file replaced"));
        }
        if !fresh {
            let m = fs::symlink_metadata(path)?;
            let mut prior = String::new();
            (&owner).take(128).read_to_string(&mut prior)?;
            if !m.file_type().is_socket()
                || m.nlink() != 1
                || m.uid() != uid()
                || m.mode() & 0o7777 != 0o600
                || record(&m) != prior
            {
                return Err(io::Error::other("unrecognized diagnostics socket residue"));
            }
            match tokio::time::timeout(Duration::from_secs(1), UnixStream::connect(path)).await {
                Ok(Err(e)) if e.kind() == io::ErrorKind::ConnectionRefused => {}
                _ => return Err(io::Error::other("diagnostics socket may be live")),
            }
            remove_matching(path, identity(&m));
        }
        validate_parent(path).map_err(io::Error::other)?;
        let listener =
            UnixListener::bind(path).inspect_err(|_| remove_matching(&marker, owner_id))?;
        let m = fs::symlink_metadata(path)?;
        if !m.file_type().is_socket() || m.uid() != uid() || m.nlink() != 1 {
            return Err(io::Error::other("diagnostics socket changed during bind"));
        }
        let bound = Self {
            listener,
            path: path.to_owned(),
            socket_id: identity(&m),
            owner,
        };
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
        bound.owner.set_len(0)?;
        bound.owner.write_all_at(record(&m).as_bytes(), 0)?;
        Ok(bound)
    }
}

fn dispatch(
    stream: UnixStream,
    lookup: impl FnOnce(&UnixStream) -> io::Result<u32>,
    serve: impl FnOnce(UnixStream),
) {
    if lookup(&stream).is_ok_and(|peer| peer == uid()) {
        serve(stream);
    }
}

impl BoundSocket {
    pub(crate) async fn serve(
        &self,
        receiver: tokio::sync::oneshot::Receiver<server_http::http::serve::FrontendMetrics>,
    ) {
        let Ok(metrics) = receiver.await else { return };
        let mut tasks = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                _ = tasks.join_next(), if !tasks.is_empty() => {}
                accepted = self.listener.accept(), if tasks.len() < 4 => {
                    let Ok((stream, _)) = accepted else {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    };
                    dispatch(stream, |s| s.peer_cred().map(|cred| cred.uid()), |stream| {
                        tasks.spawn(server_http::http::serve::serve_metrics_connection(stream, metrics.clone()));
                    });
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    fn private_dir() -> test_util::TempDir {
        let dir = test_util::tempdir();
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        dir
    }

    #[test]
    fn diagnostics_requires_canonical_paths_and_private_parents() {
        let dir = private_dir();
        let path = dir.path().join("metrics.sock");
        validate_parent(&path).unwrap();
        for invalid in [
            "",
            "/",
            "m.sock",
            "/tmp/../m.sock",
            "/tmp/./m.sock",
            "/tmp//m.sock",
            "/m.sock/",
            "/tmp/\nm.sock",
        ] {
            assert!(validate_path(Path::new(invalid)).is_err());
        }
        assert!(validate_path(&dir.path().join("x".repeat(120))).is_err());
        let link = dir.path().join("link");
        symlink(dir.path(), &link).unwrap();
        assert!(validate_parent(&link.join("metrics.sock")).is_err());
        for mode in [0o755, 0o777, 0o1700] {
            fs::set_permissions(dir.path(), fs::Permissions::from_mode(mode)).unwrap();
            assert!(validate_parent(&path).is_err());
            assert_eq!(dir.path().metadata().unwrap().mode() & 0o7777, mode);
        }
    }

    #[tokio::test]
    async fn diagnostics_rejects_unrelated_and_live_sockets_and_preserves_replacements() {
        let dir = private_dir();
        let path = dir.path().join("metrics.sock");
        fs::write(&path, "unrelated").unwrap();
        assert!(BoundSocket::bind(&path).await.is_err());
        assert_eq!(fs::read(&path).unwrap(), b"unrelated");
        fs::remove_file(&path).unwrap();
        let other = UnixListener::bind(&path).unwrap();
        assert!(BoundSocket::bind(&path).await.is_err());
        drop(other);
        assert!(BoundSocket::bind(&path).await.is_err());
        fs::remove_file(&path).unwrap();
        let bound = BoundSocket::bind(&path).await.unwrap();
        assert_eq!(path.metadata().unwrap().mode() & 0o7777, 0o600);
        assert!(BoundSocket::bind(&path).await.is_err());
        UnixStream::connect(&path).await.unwrap();
        fs::remove_file(&path).unwrap();
        let replacement = UnixListener::bind(&path).unwrap();
        drop(bound);
        UnixStream::connect(&path).await.unwrap();
        drop(replacement);
    }

    #[tokio::test]
    async fn diagnostics_recovers_matching_crash_residue_only() {
        let dir = private_dir();
        let path = dir.path().join("metrics.sock");
        let socket = UnixListener::bind(&path).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        let marker = owner_path(&path);
        fs::write(&marker, "unrelated").unwrap();
        fs::set_permissions(&marker, fs::Permissions::from_mode(0o600)).unwrap();
        assert!(BoundSocket::bind(&path).await.is_err());
        assert_eq!(fs::read(&marker).unwrap(), b"unrelated");
        fs::write(&marker, record(&path.metadata().unwrap())).unwrap();
        assert!(BoundSocket::bind(&path).await.is_err());
        drop(socket);
        drop(BoundSocket::bind(&path).await.unwrap());
        assert!(!path.exists());
        assert!(!marker.exists());
    }

    #[tokio::test]
    async fn diagnostics_checks_credentials_on_connected_streams() {
        use tokio::io::AsyncReadExt;
        let (stream, _peer) = UnixStream::pair().unwrap();
        let mut calls = 0;
        dispatch(
            stream,
            |s| s.peer_cred().map(|cred| cred.uid()),
            |_| calls += 1,
        );
        assert_eq!(calls, 1);
        for result in [Ok(uid() ^ 1), Err(io::Error::other("lookup failed"))] {
            let (stream, mut peer) = UnixStream::pair().unwrap();
            dispatch(stream, |_| result, |_| panic!("denied peer reached HTTP"));
            assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
        }
    }
}
