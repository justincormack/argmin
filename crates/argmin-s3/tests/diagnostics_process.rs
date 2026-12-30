// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Server(Child);

impl Server {
    fn terminate(&mut self) {
        // SAFETY: the child is still running and has not been reaped.
        assert_eq!(
            unsafe { libc::kill(self.0.id() as libc::pid_t, libc::SIGTERM) },
            0
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                assert!(status.success(), "{status}");
                return;
            }
            assert!(Instant::now() < deadline, "SIGTERM shutdown timed out");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        self.0.wait().unwrap();
    }
}

fn request(mut stream: impl Read + Write) -> String {
    stream
        .write_all(b"GET /v1/metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut reply = String::new();
    stream.read_to_string(&mut reply).unwrap();
    reply
}

fn gauges(path: &Path) -> BTreeMap<String, u64> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let raw = loop {
        let stream = UnixStream::connect(path).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let raw = request(stream);
        if raw.starts_with("HTTP/1.1 503") {
            assert!(Instant::now() < deadline, "snapshot stayed unavailable");
            std::thread::sleep(Duration::from_millis(5));
            continue;
        }
        assert!(raw.starts_with("HTTP/1.1 200"), "{raw}");
        break raw;
    };
    let body = raw.split_once("\r\n\r\n").unwrap().1;
    let mut values = BTreeMap::new();
    for line in body.lines() {
        let (key, value) = line.split_once(' ').unwrap();
        assert!(values
            .insert(key.to_string(), value.parse().unwrap())
            .is_none());
    }
    assert_eq!(values.len(), 16);
    assert!(values.contains_key("metadata_command_recovery_flights_max"));
    assert!(values.contains_key("inflight_requests"));
    for method in ["get", "head", "put", "delete", "post", "options", "other"] {
        for field in ["active", "waiting"] {
            assert!(values.contains_key(&format!("http_{method}_{field}")));
        }
    }
    values
}

#[test]
fn private_diagnostics_survive_restart_and_stay_off_s3() {
    let dir = test_util::tempdir();
    let root = dir.path();
    fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
    let binary = std::env::var_os("CARGO_BIN_EXE_argmin-s3")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            std::env::current_exe()
                .unwrap()
                .parent()
                .unwrap()
                .parent()
                .unwrap()
                .join("argmin-s3")
        });
    let mut crashed = false;
    for name in [
        None,
        Some("first.sock"),
        Some("first.sock"),
        Some("moved.sock"),
        None,
    ] {
        let addr = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let mut command = Command::new(&binary);
        command
            .env_clear()
            .env("ARGMIN_ACCOUNT_ID", "111122223333")
            .env("ARGMIN_ACCESS_KEY_ID", "test")
            .env("ARGMIN_SECRET_ACCESS_KEY", "test-secret")
            .env(
                "ARGMIN_SSE_S3_WRAPPING_KEY",
                "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=",
            )
            .env("ARGMIN_DATA_DIR", root.join("data"))
            .env("ARGMIN_LISTEN_ADDR", addr.to_string())
            .env("ARGMIN_WORKERS", "1")
            .env("ARGMIN_MAX_INFLIGHT_REQUESTS", "1")
            .stdin(Stdio::null());
        if let Some(name) = name {
            command.env("ARGMIN_DIAGNOSTICS_SOCKET_PATH", root.join(name));
        }
        let mut server = Server(command.spawn().unwrap());
        let deadline = Instant::now() + Duration::from_secs(20);
        let public = loop {
            assert!(
                server.0.try_wait().unwrap().is_none(),
                "server exited during startup"
            );
            if let Ok(client) = TcpStream::connect(addr) {
                break client;
            }
            assert!(Instant::now() < deadline, "startup timed out");
            std::thread::sleep(Duration::from_millis(10));
        };
        public
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        assert!(request(public).starts_with("HTTP/1.1 4"));
        let Some(name) = name else {
            for old in ["first.sock", "moved.sock"] {
                assert!(UnixStream::connect(root.join(old)).is_err());
            }
            continue;
        };
        let path = root.join(name);
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o7777,
            0o600
        );
        let mut holder = TcpStream::connect(addr).unwrap();
        holder
            .write_all(b"GET /bucket/key HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\n\r\n")
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while gauges(&path)["http_get_active"] != 1 {
            assert!(Instant::now() < deadline, "request never held admission");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(gauges(&path)["inflight_requests"], 1);
        drop(holder);
        let deadline = Instant::now() + Duration::from_secs(5);
        while gauges(&path).values().any(|value| *value != 0) {
            assert!(
                Instant::now() < deadline,
                "request never released admission"
            );
            std::thread::sleep(Duration::from_millis(5));
        }

        let owner = root.join(format!("{name}.owner"));
        assert!(owner.is_file());
        if !crashed {
            // Leave both files behind for the next startup to reclaim.
            crashed = true;
            continue;
        }
        let _stalled = UnixStream::connect(&path).unwrap();
        if name == "moved.sock" {
            for entry in [&path, &owner] {
                fs::rename(entry, entry.with_extension("saved")).unwrap();
                fs::write(entry, b"replacement").unwrap();
            }
            server.terminate();
            for entry in [&path, &owner] {
                assert_eq!(fs::read(entry).unwrap(), b"replacement");
            }
        } else {
            server.terminate();
            assert!(!path.try_exists().unwrap());
            assert!(!owner.try_exists().unwrap());
        }
    }
}
