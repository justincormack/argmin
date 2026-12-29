// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! HTTP semaphore timing, before operation selection. Keep the method set
//! bounded even for extension methods supplied by a client.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::contracts::AdmissionFailure;

const METHODS: [&str; 7] = ["GET", "HEAD", "PUT", "DELETE", "POST", "OPTIONS", "OTHER"];

pub(super) struct Metrics {
    _capacity: observability::RequestAdmissionCapacityGuard,
    #[cfg(any(test, feature = "local-debug-endpoints"))]
    limit: u64,
    classes: [Arc<Mutex<Class>>; METHODS.len()],
}

#[derive(Default, Clone, Copy)]
struct Class {
    waiting: u64,
    active: u64,
    admitted: Timing,
    finished: Timing,
    timed_out: Timing,
    closed: Timing,
    cancelled: Timing,
}

#[derive(Default, Clone, Copy)]
struct Timing {
    count: u64,
    elapsed: Duration,
}

impl Timing {
    fn record(&mut self, elapsed: Duration) {
        self.count += 1;
        self.elapsed += elapsed;
    }
}

impl Metrics {
    pub(super) fn new(limit: u64) -> Self {
        Self {
            _capacity: observability::request_admission_capacity_guard(limit),
            #[cfg(any(test, feature = "local-debug-endpoints"))]
            limit,
            classes: Default::default(),
        }
    }

    pub(super) fn begin(&self, method: &str) -> Wait {
        let index = METHODS
            .iter()
            .position(|m| *m == method)
            .unwrap_or(METHODS.len() - 1);
        let class = &self.classes[index];
        class.lock().unwrap_or_else(|e| e.into_inner()).waiting += 1;
        Wait {
            class: Some(Arc::clone(class)),
            started: Instant::now(),
        }
    }

    #[cfg(any(test, feature = "local-debug-endpoints"))]
    pub(super) fn write(&self, body: &mut String, timeout: Duration) {
        use std::fmt::Write as _;
        let _ = writeln!(body, "http_admission_limit {}", self.limit);
        let _ = writeln!(body, "http_admission_budget_us {}", timeout.as_micros());
        for (method, class) in METHODS.iter().zip(&self.classes) {
            let s = *class.lock().unwrap_or_else(|e| e.into_inner());
            for (name, value) in [("active", s.active), ("waiting", s.waiting)] {
                let _ = writeln!(body, "http_admission_{name}{{method=\"{method}\"}} {value}");
            }
            for (event, timing) in [
                ("admitted", &s.admitted),
                ("finished", &s.finished),
                ("timed_out", &s.timed_out),
                ("closed", &s.closed),
                ("cancelled", &s.cancelled),
            ] {
                let _ = writeln!(
                    body,
                    "http_admission_total{{method=\"{method}\",event=\"{event}\"}} {}",
                    timing.count
                );
                let _ = writeln!(
                    body,
                    "http_admission_elapsed_us_total{{method=\"{method}\",event=\"{event}\"}} {}",
                    timing.elapsed.as_micros()
                );
            }
        }
    }
}

pub(super) struct Wait {
    class: Option<Arc<Mutex<Class>>>,
    started: Instant,
}

impl Wait {
    pub(super) fn admit(mut self) -> Service {
        let started = Instant::now();
        let class = self.class.take().unwrap();
        {
            let mut s = class.lock().unwrap_or_else(|e| e.into_inner());
            s.waiting -= 1;
            s.active += 1;
            s.admitted.record(started - self.started);
        }
        Service { class, started }
    }

    pub(super) fn reject(mut self, failure: &AdmissionFailure) {
        let elapsed = self.started.elapsed();
        let class = self.class.take().unwrap();
        let mut s = class.lock().unwrap_or_else(|e| e.into_inner());
        s.waiting -= 1;
        match failure {
            AdmissionFailure::WaitBudget(_) => s.timed_out.record(elapsed),
            AdmissionFailure::Closed(_) => s.closed.record(elapsed),
        }
    }
}

impl Drop for Wait {
    fn drop(&mut self) {
        // The future may be cancelled while queued on the semaphore.
        if let Some(class) = &self.class {
            let elapsed = self.started.elapsed();
            let mut s = class.lock().unwrap_or_else(|e| e.into_inner());
            s.waiting -= 1;
            s.cancelled.record(elapsed);
        }
    }
}

pub(super) struct Service {
    class: Arc<Mutex<Class>>,
    started: Instant,
}

impl Drop for Service {
    fn drop(&mut self) {
        let elapsed = self.started.elapsed();
        let mut s = self.class.lock().unwrap_or_else(|e| e.into_inner());
        s.active -= 1;
        s.finished.record(elapsed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::HttpRequestAdmission;
    use tokio::sync::Semaphore;

    #[tokio::test]
    async fn service_follows_the_last_permit_owner() {
        let metrics = Metrics::new(1);
        let semaphore = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&semaphore).acquire_owned().await.unwrap();
        let mut wait = metrics.begin("GET");
        wait.started -= Duration::from_millis(3);
        let mut service = wait.admit();
        service.started -= Duration::from_millis(7);
        let request = HttpRequestAdmission::with_service(permit, Some(service));
        let response = request.clone();
        drop(request);
        let class = &metrics.classes[0];
        {
            let s = class.lock().unwrap();
            assert_eq!(
                (s.waiting, s.active, s.admitted.count, s.finished.count),
                (0, 1, 1, 0)
            );
            assert!(s.admitted.elapsed >= Duration::from_millis(3));
        }
        assert_eq!(semaphore.available_permits(), 0);
        drop(response);
        assert_eq!(semaphore.available_permits(), 1);
        let s = class.lock().unwrap();
        assert_eq!((s.active, s.finished.count), (0, 1));
        assert!(s.finished.elapsed >= Duration::from_millis(7));
    }

    #[tokio::test]
    async fn unknown_methods_share_one_class_and_cancellation_is_distinct_from_closure() {
        let metrics = Metrics::new(1);
        let cancelled = metrics.begin("UNTRUSTED");
        let closed = metrics.begin("ANOTHER");
        let semaphore = Semaphore::new(0);
        let class = metrics.classes.last().unwrap();
        assert_eq!(class.lock().unwrap().waiting, 2);
        drop(cancelled);
        semaphore.close();
        closed.reject(&AdmissionFailure::Closed(
            semaphore.acquire().await.unwrap_err(),
        ));
        let s = class.lock().unwrap();
        assert_eq!(
            (
                s.waiting,
                s.active,
                s.cancelled.count,
                s.closed.count,
                s.timed_out.count
            ),
            (0, 0, 1, 1, 0)
        );
        drop(s);
        let mut body = String::new();
        metrics.write(&mut body, Duration::from_secs(1));
        assert!(!body.contains("UNTRUSTED"));
        assert!(body.contains(r#"http_admission_total{method="OTHER",event="closed"} 1"#));
    }
}
