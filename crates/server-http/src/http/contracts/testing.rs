// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Test controls are keyed by a unique trusted server host, never by a caller's
//! operation, stage, identity, or allowed set. Observations hold weak sources.
//! Faults replace only neutral sources at the actual execution mapping boundary.

use super::mapped::Observation;
use crate::error::ServerError;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};

type Observer = Arc<dyn Fn(Observation) + Send + Sync>;
#[derive(Debug)]
pub(in crate::http) enum CompletionObservation {
    BodyDrop {
        status: u16,
        suppressed_head: bool,
        diagnostic_finished: bool,
    },
    Body {
        status: u16,
        outcome: &'static str,
    },
    Transport {
        status: u16,
        committed: bool,
        completed: bool,
        source_complete: bool,
        suppressed_head: bool,
    },
}
type CompletionObserver = Arc<dyn Fn(CompletionObservation) + Send + Sync>;
pub(in crate::http) enum OutgoingAction {
    Panic(Box<dyn std::any::Any + Send>),
    Pause {
        entered: tokio::sync::oneshot::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
    },
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::http) enum RequestWorkerPoint {
    BufferedDispatch,
    RoutingBucketObservation,
    Preparation,
    SinglePut,
    SessionStart,
    Append,
    Finalize,
}

type WorkGate = (
    tokio::sync::oneshot::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);
type PutCommitAction = Box<dyn FnOnce(&crate::http::HttpFrontend) + Send>;
struct Controls {
    before_region_bucket_observation: Option<PutCommitAction>,
    after_put_owner_precheck: Option<PutCommitAction>,
    before_put_commit: Option<PutCommitAction>,
    observer: Observer,
    preparation_gate: Option<WorkGate>,
    request_panic: Option<(RequestWorkerPoint, Box<dyn std::any::Any + Send>)>,
    mapped_release: Option<tokio::sync::oneshot::Sender<()>>,
    completion: Option<CompletionObserver>,
    production_policy: bool,
    execution_source: Option<Arc<ServerError>>,
    outgoing_action: Option<OutgoingAction>,
    worker_finished: Option<tokio::sync::oneshot::Sender<()>>,
    record_lifecycle: bool,
    cors_gate: Option<(
        tokio::sync::oneshot::Sender<()>,
        std::sync::mpsc::Receiver<()>,
    )>,
    cors_finished: Option<tokio::sync::oneshot::Sender<()>>,
    legacy_cors_gate: Option<(
        tokio::sync::oneshot::Sender<()>,
        std::sync::mpsc::Receiver<()>,
    )>,
    cors_enrichment_gate: Option<(
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
}
fn controls() -> &'static Mutex<BTreeMap<String, Controls>> {
    static CONTROLS: OnceLock<Mutex<BTreeMap<String, Controls>>> = OnceLock::new();
    CONTROLS.get_or_init(Mutex::default)
}

pub(in crate::http) struct ObserverGuard(String);

pub(in crate::http) fn observe_host(
    host_id: &str,
    observer: impl Fn(Observation) + Send + Sync + 'static,
) -> ObserverGuard {
    let mut controls = controls().lock().unwrap_or_else(|p| p.into_inner());
    let std::collections::btree_map::Entry::Vacant(entry) = controls.entry(host_id.to_string())
    else {
        panic!("test controls already registered for this server host");
    };
    entry.insert(Controls {
        before_region_bucket_observation: None,
        after_put_owner_precheck: None,
        before_put_commit: None,
        observer: Arc::new(observer),
        preparation_gate: None,
        request_panic: None,
        mapped_release: None,
        completion: None,
        production_policy: false,
        execution_source: None,
        outgoing_action: None,
        worker_finished: None,
        record_lifecycle: false,
        cors_gate: None,
        cors_finished: None,
        legacy_cors_gate: None,
        cors_enrichment_gate: None,
    });
    ObserverGuard(host_id.to_string())
}

pub(super) fn before_put_commit(frontend: &crate::http::HttpFrontend) {
    let action = controls()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get_mut(frontend.host_id.as_ref())
        .and_then(|controls| controls.before_put_commit.take());
    if let Some(action) = action {
        action(frontend);
    }
}

pub(in crate::http) fn before_region_bucket_observation(frontend: &crate::http::HttpFrontend) {
    let action = controls()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get_mut(frontend.host_id.as_ref())
        .and_then(|controls| controls.before_region_bucket_observation.take());
    if let Some(action) = action {
        action(frontend);
    }
}

pub(super) fn after_put_owner_precheck(frontend: &crate::http::HttpFrontend) {
    let action = controls()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get_mut(frontend.host_id.as_ref())
        .and_then(|controls| controls.after_put_owner_precheck.take());
    if let Some(action) = action {
        action(frontend);
    }
}

impl ObserverGuard {
    pub(in crate::http) fn on_next_region_bucket_observation(
        &self,
        action: impl FnOnce(&crate::http::HttpFrontend) + Send + 'static,
    ) {
        let previous = controls()
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(&self.0)
            .unwrap()
            .before_region_bucket_observation
            .replace(Box::new(action));
        assert!(previous.is_none());
    }
    pub(in crate::http) fn on_next_put_owner_precheck(
        &self,
        action: impl FnOnce(&crate::http::HttpFrontend) + Send + 'static,
    ) {
        let previous = controls()
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(&self.0)
            .unwrap()
            .after_put_owner_precheck
            .replace(Box::new(action));
        assert!(previous.is_none());
    }

    pub(in crate::http) fn on_next_put_commit(
        &self,
        action: impl FnOnce(&crate::http::HttpFrontend) + Send + 'static,
    ) {
        let previous = controls()
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(&self.0)
            .unwrap()
            .before_put_commit
            .replace(Box::new(action));
        assert!(previous.is_none());
    }

    /// Watches the next mapped owner's actual destruction, not client EOF or
    /// a transport notification issued while its source is still owned.
    pub(in crate::http) fn next_mapped_release(&self) -> tokio::sync::oneshot::Receiver<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let previous = controls()
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(&self.0)
            .unwrap()
            .mapped_release
            .replace(tx);
        assert!(previous.is_none());
        rx
    }
    pub(in crate::http) fn panic_next_request_worker(
        &self,
        point: RequestWorkerPoint,
        payload: Box<dyn std::any::Any + Send>,
    ) {
        let previous = controls()
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(&self.0)
            .unwrap()
            .request_panic
            .replace((point, payload));
        assert!(previous.is_none());
    }
    pub(in crate::http) fn observe_completion(
        &self,
        observer: impl Fn(CompletionObservation) + Send + Sync + 'static,
    ) {
        let previous = controls()
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(&self.0)
            .unwrap()
            .completion
            .replace(Arc::new(observer));
        drop(previous);
    }
    pub(in crate::http) fn pause_next_preparation(
        &self,
        entered: tokio::sync::oneshot::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
    ) {
        let mut controls = controls().lock().unwrap_or_else(|p| p.into_inner());
        let control = controls.get_mut(&self.0).unwrap();
        assert!(control.preparation_gate.is_none());
        control.preparation_gate = Some((entered, release));
    }
    pub(in crate::http) fn pause_next_cors_lookup(
        &self,
        entered: tokio::sync::oneshot::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
        finished: tokio::sync::oneshot::Sender<()>,
    ) {
        let mut controls = controls().lock().unwrap_or_else(|p| p.into_inner());
        let control = controls.get_mut(&self.0).unwrap();
        assert!(control.cors_gate.is_none() && control.cors_finished.is_none());
        control.cors_gate = Some((entered, release));
        control.cors_finished = Some(finished);
    }
    pub(in crate::http) fn pause_next_legacy_cors_enrichment(
        &self,
        entered: tokio::sync::oneshot::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
    ) {
        let mut controls = controls().lock().unwrap_or_else(|p| p.into_inner());
        let control = controls.get_mut(&self.0).unwrap();
        assert!(control.legacy_cors_gate.is_none());
        control.legacy_cors_gate = Some((entered, release));
    }
    pub(in crate::http) fn pause_next_cors_enrichment(
        &self,
        entered: tokio::sync::oneshot::Sender<()>,
        release: tokio::sync::oneshot::Receiver<()>,
    ) {
        let mut controls = controls().lock().unwrap_or_else(|p| p.into_inner());
        let control = controls.get_mut(&self.0).unwrap();
        assert!(control.cors_enrichment_gate.is_none());
        control.cors_enrichment_gate = Some((entered, release));
    }
    pub(in crate::http) fn control_next_outgoing_read(
        &self,
        action: OutgoingAction,
        finished: tokio::sync::oneshot::Sender<()>,
    ) {
        let mut controls = controls().lock().unwrap_or_else(|p| p.into_inner());
        let control = controls.get_mut(&self.0).unwrap();
        assert!(control.outgoing_action.is_none() && control.worker_finished.is_none());
        control.outgoing_action = Some(action);
        control.worker_finished = Some(finished);
        control.record_lifecycle = true;
    }
    pub(in crate::http) fn use_production_policy(&self) {
        controls()
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(&self.0)
            .unwrap()
            .production_policy = true;
    }
    pub(in crate::http) fn replace_next_execution_source(&self, source: Arc<ServerError>) {
        let previous = controls()
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(&self.0)
            .unwrap()
            .execution_source
            .replace(source);
        drop(previous);
    }
}

impl Drop for ObserverGuard {
    fn drop(&mut self) {
        let control = controls()
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.0);
        drop(control);
    }
}

pub(super) fn production_policy(host_id: &str) -> bool {
    controls()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(host_id)
        .is_some_and(|control| control.production_policy)
}

pub(super) fn take_execution_source(host_id: &str) -> Option<Arc<ServerError>> {
    controls()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get_mut(host_id)
        .and_then(|control| control.execution_source.take())
}

pub(super) struct MappedRelease(Option<tokio::sync::oneshot::Sender<()>>);
impl Drop for MappedRelease {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}
pub(super) fn take_mapped_release(host: &str) -> Option<MappedRelease> {
    controls()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get_mut(host)
        .and_then(|control| control.mapped_release.take())
        .map(|tx| MappedRelease(Some(tx)))
}

pub(in crate::http) fn before_request_worker(host_id: &str, point: RequestWorkerPoint) {
    let payload = {
        let mut controls = controls().lock().unwrap_or_else(|p| p.into_inner());
        controls.get_mut(host_id).and_then(|control| {
            if control
                .request_panic
                .as_ref()
                .is_some_and(|(expected, _)| *expected == point)
            {
                control.request_panic.take().map(|(_, payload)| payload)
            } else {
                None
            }
        })
    };
    if let Some(payload) = payload {
        std::panic::resume_unwind(payload);
    }
}

pub(super) fn before_preparation(host_id: &str) {
    let gate = controls()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get_mut(host_id)
        .and_then(|control| control.preparation_gate.take());
    if let Some((entered, release)) = gate {
        let _ = entered.send(());
        let _ = release.recv();
    }
}

pub(in crate::http) fn before_cors_lookup(host_id: &str) {
    let gate = controls()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get_mut(host_id)
        .and_then(|control| control.cors_gate.take());
    if let Some((entered, release)) = gate {
        let _ = entered.send(());
        let _ = release.recv();
    }
}

pub(in crate::http) fn before_legacy_cors_enrichment(host_id: &str) {
    let gate = controls()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get_mut(host_id)
        .and_then(|control| control.legacy_cors_gate.take());
    if let Some((entered, release)) = gate {
        let _ = entered.send(());
        let _ = release.recv();
    }
}

pub(in crate::http) async fn before_cors_enrichment(host_id: &str) {
    let gate = controls()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get_mut(host_id)
        .and_then(|control| control.cors_enrichment_gate.take());
    if let Some((entered, release)) = gate {
        let _ = entered.send(());
        let _ = release.await;
    }
}

pub(in crate::http) fn cors_worker_finished(host_id: &str) {
    let finished = controls()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get_mut(host_id)
        .and_then(|control| control.cors_finished.take());
    if let Some(finished) = finished {
        let _ = finished.send(());
    }
}

pub(in crate::http) fn before_outgoing_read(host_id: &str) {
    let action = controls()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get_mut(host_id)
        .and_then(|control| control.outgoing_action.take());
    match action {
        Some(OutgoingAction::Panic(payload)) => std::panic::resume_unwind(payload),
        Some(OutgoingAction::Pause { entered, release }) => {
            let _ = entered.send(());
            let _ = release.recv();
        }
        None => {}
    }
}

pub(in crate::http) fn outgoing_worker_finished(host_id: &str) {
    let finished = controls()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get_mut(host_id)
        .and_then(|control| control.worker_finished.take());
    if let Some(finished) = finished {
        let _ = finished.send(());
    }
}

pub(super) fn lifecycle(host_id: &str, observation: Observation) {
    let observer = controls()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(host_id)
        .filter(|control| control.record_lifecycle)
        .map(|control| Arc::clone(&control.observer));
    if let Some(observer) = observer {
        observer(observation);
    }
}

pub(in crate::http) fn completed(host_id: &str, observation: CompletionObservation) {
    let observer = controls()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(host_id)
        .and_then(|control| control.completion.clone());
    if let Some(observer) = observer {
        observer(observation);
    }
}

pub(super) fn mapped_created(host_id: &str, observation: Observation) {
    let observer = controls()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(host_id)
        .map(|control| Arc::clone(&control.observer));
    // Neither callbacks nor dropping captured resources run under the lock.
    if let Some(observer) = observer {
        observer(observation);
    }
}
