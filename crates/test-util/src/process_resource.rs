// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, Mutex, Once, RwLock};

type ExitCallback = Box<dyn FnOnce() + Send>;

static REGISTER_EXIT: Once = Once::new();
static EXIT_CALLBACKS: Mutex<Vec<ExitCallback>> = Mutex::new(Vec::new());

extern "C" fn cleanup() {
    loop {
        let callback = EXIT_CALLBACKS
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .pop();
        let Some(callback) = callback else {
            break;
        };
        // Destructors may join threads or acquire other locks.
        callback();
    }
}

/// A shared test resource that is dropped even when its owner is a static.
///
/// Resources still alive at orderly process exit are dropped in reverse
/// construction order. Initialize native libraries before constructing the
/// first resource so their exit callbacks run after this cleanup. Destructors
/// must finish without panicking. Do not exit the process from inside `with`.
pub struct ProcessResource<T>(Arc<RwLock<Option<T>>>);

impl<T: Send + Sync + 'static> ProcessResource<T> {
    pub fn new(value: T) -> Self {
        REGISTER_EXIT.call_once(|| {
            // SAFETY: cleanup has the C ABI, takes no arguments, and remains
            // available until process exit. atexit retains no Rust references.
            assert_eq!(unsafe { libc::atexit(cleanup) }, 0, "register test cleanup");
        });
        let value = Arc::new(RwLock::new(Some(value)));
        let weak = Arc::downgrade(&value);
        EXIT_CALLBACKS
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(Box::new(move || {
                if let Some(value) = weak.upgrade() {
                    let owned = value
                        .write()
                        .unwrap_or_else(|error| error.into_inner())
                        .take();
                    drop(owned);
                }
            }));
        Self(value)
    }

    /// Borrow the resource for one operation, without letting references escape.
    pub fn with<R>(&self, operation: impl FnOnce(&T) -> R) -> R {
        let value = self.0.read().unwrap_or_else(|error| error.into_inner());
        operation(value.as_ref().expect("test resource used after shutdown"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct Worker {
        stop: Arc<AtomicBool>,
        handle: Option<std::thread::JoinHandle<()>>,
    }

    impl Worker {
        fn new(path: PathBuf, label: &'static str) -> Self {
            let stop = Arc::new(AtomicBool::new(false));
            let stopping = Arc::clone(&stop);
            let handle = std::thread::spawn(move || {
                while !stopping.load(Ordering::Acquire) {
                    std::thread::park();
                }
                let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
                writeln!(file, "{label}").unwrap();
            });
            Self {
                stop,
                handle: Some(handle),
            }
        }
    }

    impl Drop for Worker {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Release);
            let handle = self.handle.take().unwrap();
            handle.thread().unpark();
            handle.join().unwrap();
        }
    }

    #[test]
    fn process_exit_joins_workers_in_reverse_order() {
        const CHILD: &str = "ARGMIN_PROCESS_RESOURCE_EXIT_CHILD";
        if let Some(path) = std::env::var_os(CHILD) {
            let path = PathBuf::from(path);
            let first = ProcessResource::new(Worker::new(path.clone(), "first"));
            first.with(|worker| assert!(!worker.stop.load(Ordering::Acquire)));
            let _ = Box::leak(Box::new(first));
            let _ = Box::leak(Box::new(ProcessResource::new(Worker::new(
                path.clone(),
                "second",
            ))));
            // Scoped resources must be dropped normally, without a second
            // destruction when the weak exit callback later runs.
            drop(ProcessResource::new(Worker::new(path, "scoped")));
            return;
        }
        let dir = crate::tempdir();
        let path = dir.path().join("exit-order");
        std::fs::write(&path, "").unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "process_resource::tests::process_exit_joins_workers_in_reverse_order",
                "--nocapture",
            ])
            .env(CHILD, &path)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert_eq!(
            std::fs::read_to_string(path).unwrap(),
            "scoped\nsecond\nfirst\n"
        );
    }
}
