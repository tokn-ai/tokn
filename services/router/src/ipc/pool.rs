//! Live request assignment, readiness checks, and response-lifetime accounting.

use super::protocol::{WireContext, CONNECT_TIMEOUT, CONTEXT_HEADER, MAX_CONTEXT_BYTES, PROTOCOL_VERSION, READY_PATH};
use super::reload::{invalid, GenerationLease, GENERATION_HEADER, LEASE_CAPABILITY};
use super::transport::{exchange, strip_connection_headers, strip_internal_headers};
use super::WorkerInfo;
use crate::dispatch::{DispatchContext, RequestDispatcher};
use crate::frontend::FrontendReloadHandle;
use crate::routing::{AbTestStatus, RolloutPolicy, RoutingControl, RoutingReport, WorkerState, WorkerStatus};
use crate::v2::{ReloadError, ReloadReport};
use anyhow::{Context, Result};
use async_trait::async_trait;
use axum::body::Body;
use axum::extract::Request;
use axum::http::HeaderValue;
use axum::response::Response;
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use http_body::{Frame, SizeHint};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context as TaskContext, Poll};
use std::time::Instant;
use tokn_policy::{GatewayPlan, ListenerPlan};

#[derive(Clone, Debug)]
pub struct WorkerEndpoint {
  pub worker_id: String,
  pub socket_path: PathBuf,
  pub weight: u32,
}

/// Deterministic weighted request assignment. A request is selected once and
/// never replayed on another worker after a transport failure.
pub struct WorkerPool {
  routing: parking_lot::RwLock<RoutingTable>,
  expected: parking_lot::RwLock<Option<WorkerInfo>>,
  update_lock: tokio::sync::Mutex<()>,
  next: AtomicU64,
}

// A live ingress generation follows normal worker registration and weighting.
// At reload its final target is frozen for requests still completing admission.
#[derive(Default)]
struct DispatchGeneration {
  frozen: OnceLock<FrozenWorker>,
}

struct FrozenWorker {
  endpoint: WorkerEndpoint,
  owner: Arc<WorkerStats>,
  lease: Arc<GenerationLease>,
}

impl Drop for FrozenWorker {
  fn drop(&mut self) {
    self.owner.admission_generations.fetch_sub(1, Ordering::Release);
    self.owner.changed.notify_waiters();
  }
}

struct GenerationDispatcher {
  pool: Arc<WorkerPool>,
  generation: Arc<DispatchGeneration>,
}

struct RoutingTable {
  dispatch_generation: Arc<DispatchGeneration>,
  config_generation: u64,
  ab_test: Option<AbTest>,
  main_worker_id: Option<String>,
  workers: Vec<WorkerEndpoint>,
  stats: Vec<Arc<WorkerStats>>,
  weights: Vec<u32>,
  total_weight: u64,
  generation: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RegistrationMode {
  Current,
  Candidate,
  AbTest,
}

struct AbTest {
  baseline_worker_id: String,
  worker_id: String,
  started: Instant,
  policy: RolloutPolicy,
  duration_seconds: u64,
}

impl AbTest {
  fn progress(&self, now: Instant) -> (u64, u32) {
    let elapsed = now
      .saturating_duration_since(self.started)
      .as_secs()
      .min(self.duration_seconds);
    if elapsed == self.duration_seconds {
      return (elapsed, self.policy.completion_percent);
    }
    let mut remaining = elapsed;
    let mut previous = self.policy.initial_percent;
    for stage in &self.policy.stages {
      if remaining < stage.duration_seconds {
        let delta = i128::from(stage.traffic_percent) - i128::from(previous);
        let percent = i128::from(previous) + delta * i128::from(remaining) / i128::from(stage.duration_seconds);
        return (elapsed, percent as u32);
      }
      remaining -= stage.duration_seconds;
      previous = stage.traffic_percent;
    }
    unreachable!("validated stages cover the policy duration")
  }

  fn status(&self, now: Instant) -> AbTestStatus {
    let (elapsed_seconds, traffic_percent) = self.progress(now);
    AbTestStatus {
      baseline_worker_id: self.baseline_worker_id.clone(),
      worker_id: self.worker_id.clone(),
      elapsed_seconds,
      duration_seconds: self.duration_seconds,
      traffic_percent,
      rollout_policy: Some(self.policy.clone()),
    }
  }
}

impl RoutingTable {
  fn report(&self, now: Instant) -> RoutingReport {
    RoutingReport {
      generation: self.generation,
      main_worker_id: self.main_worker_id.clone(),
      ab_test: self.ab_test.as_ref().map(|experiment| experiment.status(now)),
      workers: self
        .workers
        .iter()
        .enumerate()
        .map(|(index, worker)| {
          let stats = &self.stats[index];
          WorkerStatus {
            worker_id: worker.worker_id.clone(),
            version: stats.version.read().clone(),
            weight: self.weights[index],
            state: *stats.state.read(),
            in_flight: stats.in_flight.load(Ordering::Relaxed),
            requests: stats.requests.load(Ordering::Relaxed),
            completed: stats.completed.load(Ordering::Relaxed),
            cancelled: stats.cancelled.load(Ordering::Relaxed),
            transport_errors: stats.transport_errors.load(Ordering::Relaxed),
            http_errors: stats.http_errors.load(Ordering::Relaxed),
            response_headers_ms_total: stats.response_headers_ms_total.load(Ordering::Relaxed),
            duration_ms_total: stats.duration_ms_total.load(Ordering::Relaxed),
          }
        })
        .collect(),
    }
  }

  fn advance_ab_test(&mut self, now: Instant) {
    let Some(experiment) = &self.ab_test else {
      return;
    };
    let baseline = self
      .workers
      .iter()
      .position(|worker| worker.worker_id == experiment.baseline_worker_id);
    let candidate = self
      .workers
      .iter()
      .position(|worker| worker.worker_id == experiment.worker_id);
    let (Some(baseline), Some(candidate)) = (baseline, candidate) else {
      self.ab_test = None;
      return;
    };
    let (elapsed_seconds, percent) = experiment.progress(now);
    if elapsed_seconds == experiment.duration_seconds {
      self.weights[baseline] = 100 - percent;
      self.weights[candidate] = percent;
      self.total_weight = 100;
      self.stats[baseline].keep_alive.store(false, Ordering::Release);
      self.stats[candidate].keep_alive.store(false, Ordering::Release);
      self.stats[baseline].changed.notify_waiters();
      self.stats[candidate].changed.notify_waiters();
      self.ab_test = None;
      self.advance_main();
      self.generation += 1;
      tracing::info!(
        traffic_percent = percent,
        "rollout policy complete; zero-weight workers drain"
      );
      return;
    }
    if self.weights[candidate] != percent {
      self.weights[candidate] = percent;
      self.weights[baseline] = 100 - percent;
      self.generation += 1;
    }
  }

  fn cancel_ab_test_for(&mut self, worker_id: &str) {
    if self
      .ab_test
      .as_ref()
      .is_some_and(|experiment| experiment.worker_id == worker_id || experiment.baseline_worker_id == worker_id)
    {
      self.ab_test = None;
    }
  }

  fn advance_main(&mut self) {
    let eligible = |index: usize| *self.stats[index].state.read() != WorkerState::Exiting;
    if self.workers.iter().enumerate().any(|(index, worker)| {
      self.main_worker_id.as_ref() == Some(&worker.worker_id) && eligible(index) && self.weights[index] > 0
    }) {
      return;
    }
    let replacement = (0..self.workers.len())
      .rev()
      .find(|&index| eligible(index) && self.weights[index] > 0)
      .or_else(|| (0..self.workers.len()).rev().find(|&index| eligible(index)));
    for stats in &self.stats {
      if *stats.state.read() == WorkerState::Current {
        *stats.state.write() = WorkerState::Stale;
        stats.changed.notify_waiters();
      }
    }
    self.main_worker_id = replacement.map(|index| {
      *self.stats[index].state.write() = WorkerState::Current;
      self.stats[index].changed.notify_waiters();
      if self.weights[index] == 0 {
        self.weights[index] = 1;
        self.total_weight += 1;
      }
      self.workers[index].worker_id.clone()
    });
  }
}

#[derive(Default)]
struct WorkerStats {
  state: parking_lot::RwLock<WorkerState>,
  keep_alive: std::sync::atomic::AtomicBool,
  changed: tokio::sync::Notify,
  version: parking_lot::RwLock<Option<String>>,
  generation: parking_lot::RwLock<Option<Arc<GenerationLease>>>,
  in_flight: AtomicU64,
  admission_generations: AtomicU64,
  requests: AtomicU64,
  completed: AtomicU64,
  cancelled: AtomicU64,
  transport_errors: AtomicU64,
  http_errors: AtomicU64,
  response_headers_ms_total: AtomicU64,
  duration_ms_total: AtomicU64,
}

impl WorkerPool {
  pub fn new(workers: Vec<WorkerEndpoint>) -> Result<Self> {
    let mut ids = BTreeSet::new();
    let mut paths = BTreeSet::new();
    for worker in &workers {
      anyhow::ensure!(!worker.worker_id.trim().is_empty(), "worker id must not be empty");
      anyhow::ensure!(ids.insert(&worker.worker_id), "duplicate worker id");
      anyhow::ensure!(paths.insert(&worker.socket_path), "duplicate worker socket");
    }
    let total_weight = workers.iter().map(|worker| u64::from(worker.weight)).sum();
    anyhow::ensure!(total_weight > 0, "at least one worker must have a positive weight");
    let main_worker_id = workers
      .iter()
      .rev()
      .find(|worker| worker.weight > 0)
      .map(|worker| worker.worker_id.clone());
    let weights = workers.iter().map(|worker| worker.weight).collect();
    let stats = workers
      .iter()
      .map(|worker| {
        let stats = Arc::new(WorkerStats::default());
        stats.keep_alive.store(true, Ordering::Relaxed);
        if main_worker_id.as_ref() == Some(&worker.worker_id) {
          *stats.state.write() = WorkerState::Current;
        }
        stats
      })
      .collect();
    Ok(Self {
      routing: parking_lot::RwLock::new(RoutingTable {
        dispatch_generation: Arc::default(),
        config_generation: 1,
        ab_test: None,
        main_worker_id,
        workers,
        stats,
        weights,
        total_weight,
        generation: 1,
      }),
      expected: parking_lot::RwLock::new(None),
      update_lock: tokio::sync::Mutex::new(()),
      next: AtomicU64::new(0),
    })
  }

  /// Verify every configured worker, including zero-weight candidates, before binding the frontend.
  pub async fn check_ready(&self, plan: &GatewayPlan) -> Result<()> {
    let _update = self.update_lock.lock().await;
    let expected = WorkerInfo::new(plan, "frontend")?;
    let (workers, stats) = {
      let routing = self.routing.read();
      (routing.workers.clone(), routing.stats.clone())
    };
    for (worker, stats) in workers.iter().zip(stats) {
      let existing = stats.generation.read().clone();
      let (info, lease) = verify_and_pin(worker, &expected, existing).await?;
      *stats.version.write() = Some(info.version);
      *stats.generation.write() = lease;
    }
    // Only the startup readiness check establishes the initial manifest. Once a
    // generation is published, its coordinator owns the admission contract.
    let mut manifest = self.expected.write();
    if manifest.is_none() {
      *manifest = Some(expected);
    }
    Ok(())
  }

  /// A frontend may bind before its first worker arrives.
  pub fn empty(plan: &GatewayPlan) -> Result<Self> {
    Ok(Self {
      routing: parking_lot::RwLock::new(RoutingTable {
        dispatch_generation: Arc::default(),
        config_generation: 1,
        ab_test: None,
        main_worker_id: None,
        workers: Vec::new(),
        stats: Vec::new(),
        weights: Vec::new(),
        total_weight: 0,
        generation: 0,
      }),
      expected: parking_lot::RwLock::new(Some(WorkerInfo::new(plan, "frontend")?)),
      update_lock: tokio::sync::Mutex::new(()),
      next: AtomicU64::new(0),
    })
  }

  /// Validate before atomically promoting the newcomer. Previous workers become stale and
  /// may take over again until they claim automatic exit after draining.
  pub async fn register(&self, worker: WorkerEndpoint) -> Result<()> {
    self.register_inner(worker, RegistrationMode::Current, None).await
  }

  pub async fn register_candidate(&self, worker: WorkerEndpoint) -> Result<()> {
    self.register_inner(worker, RegistrationMode::Candidate, None).await
  }

  /// Initialize an immutable policy against the sole active baseline worker.
  pub async fn register_rollout(&self, worker: WorkerEndpoint, policy: RolloutPolicy) -> Result<()> {
    policy.validate()?;
    self
      .register_inner(worker, RegistrationMode::AbTest, Some(policy))
      .await
  }

  /// Called by the frontend clock independently of request arrivals.
  pub fn advance_ab_test(&self) {
    self.routing.write().advance_ab_test(Instant::now());
  }

  /// Observe the active worker table without advancing the rollout clock.
  pub fn routing_snapshot(&self) -> RoutingReport {
    self.routing.read().report(Instant::now())
  }

  async fn register_inner(
    &self,
    worker: WorkerEndpoint,
    mode: RegistrationMode,
    policy: Option<RolloutPolicy>,
  ) -> Result<()> {
    let candidate = mode == RegistrationMode::Candidate;
    let _update = self.update_lock.lock().await;
    anyhow::ensure!(!worker.worker_id.trim().is_empty(), "worker id must not be empty");
    let expected = self.expected.read().clone().context("missing frontend manifest")?;
    let (info, lease) = verify_and_pin(&worker, &expected, None).await?;
    let mut routing = self.routing.write();
    anyhow::ensure!(
      !routing
        .workers
        .iter()
        .any(|old| old.worker_id == worker.worker_id || old.socket_path == worker.socket_path),
      "worker is already registered"
    );
    anyhow::ensure!(
      !candidate || routing.total_weight > 0,
      "start a primary worker before registering a candidate"
    );
    let baseline = if mode == RegistrationMode::AbTest {
      anyhow::ensure!(
        routing.ab_test.is_none(),
        "an A/B test is already active; cancel it with a manual weight update first"
      );
      let active = routing
        .weights
        .iter()
        .enumerate()
        .filter(|(_, weight)| **weight > 0)
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
      anyhow::ensure!(
        active.len() == 1,
        "--ab-test requires exactly one active baseline worker"
      );
      Some(active[0])
    } else {
      None
    };
    if mode == RegistrationMode::Current {
      routing.ab_test = None;
      for stats in &routing.stats {
        if *stats.state.read() != WorkerState::Exiting {
          *stats.state.write() = WorkerState::Stale;
        }
        stats.keep_alive.store(false, Ordering::Release);
        stats.changed.notify_waiters();
      }
      routing.weights.fill(0);
    }
    let initial_percent = policy.as_ref().map_or(0, |policy| policy.initial_percent);
    if let Some(baseline) = baseline {
      let policy = policy.context("missing rollout policy")?;
      let duration_seconds = policy.validate()?;
      *routing.stats[baseline].state.write() = WorkerState::Stale;
      routing.stats[baseline].keep_alive.store(false, Ordering::Release);
      routing.weights[baseline] = 100 - initial_percent;
      routing.ab_test = Some(AbTest {
        baseline_worker_id: routing.workers[baseline].worker_id.clone(),
        worker_id: worker.worker_id.clone(),
        started: Instant::now(),
        policy,
        duration_seconds,
      });
      routing.stats[baseline].changed.notify_waiters();
    }
    let stats = Arc::new(WorkerStats::default());
    *stats.version.write() = Some(info.version);
    *stats.generation.write() = lease;
    *stats.state.write() = if candidate {
      WorkerState::Stale
    } else {
      WorkerState::Current
    };
    stats.keep_alive.store(candidate, Ordering::Release);
    if !candidate {
      routing.main_worker_id = Some(worker.worker_id.clone());
    }
    routing.workers.push(worker);
    routing.stats.push(stats);
    routing.weights.push(match mode {
      RegistrationMode::Current => 1,
      RegistrationMode::Candidate => 0,
      RegistrationMode::AbTest => initial_percent,
    });
    if !candidate {
      routing.total_weight = if baseline.is_some() { 100 } else { 1 };
    }
    routing.generation += 1;
    Ok(())
  }

  /// Stop new admissions while retaining response leases and the worker record.
  pub fn retire(&self, worker_id: &str) -> Result<()> {
    let mut routing = self.routing.write();
    let index = routing
      .workers
      .iter()
      .position(|worker| worker.worker_id == worker_id)
      .context("unknown worker")?;
    if *routing.stats[index].state.read() != WorkerState::Exiting {
      routing.cancel_ab_test_for(worker_id);
      *routing.stats[index].state.write() = WorkerState::Exiting;
      routing.total_weight -= u64::from(routing.weights[index]);
      routing.weights[index] = 0;
      routing.advance_main();
      routing.generation += 1;
      routing.stats[index].changed.notify_waiters();
    }
    Ok(())
  }

  pub fn disconnect(&self, worker_id: &str) {
    let mut routing = self.routing.write();
    if let Some(index) = routing.workers.iter().position(|worker| worker.worker_id == worker_id) {
      routing.cancel_ab_test_for(worker_id);
      routing.total_weight -= u64::from(routing.weights[index]);
      routing.weights[index] = 0;
      *routing.stats[index].state.write() = WorkerState::Exiting;
      routing.stats[index].changed.notify_waiters();
      routing.workers.remove(index);
      routing.stats.remove(index);
      routing.weights.remove(index);
      routing.advance_main();
      routing.generation += 1;
    }
  }

  pub async fn wait_retired(&self, worker_id: &str) -> Result<()> {
    let stats = {
      let routing = self.routing.read();
      let index = routing
        .workers
        .iter()
        .position(|worker| worker.worker_id == worker_id)
        .context("unknown worker")?;
      routing.stats[index].clone()
    };
    loop {
      let changed = stats.changed.notified();
      tokio::pin!(changed);
      changed.as_mut().enable();
      {
        // Claim automatic exit under the admission lock. A stale worker may be
        // promoted again until this transition, but never after exit is sent.
        let mut routing = self.routing.write();
        let index = routing
          .workers
          .iter()
          .position(|worker| worker.worker_id == worker_id)
          .context("worker disconnected")?;
        let state = *stats.state.read();
        let idle_stale =
          state == WorkerState::Stale && routing.weights[index] == 0 && !stats.keep_alive.load(Ordering::Acquire);
        if (state == WorkerState::Exiting || idle_stale)
          && stats.in_flight.load(Ordering::Acquire) == 0
          && stats.admission_generations.load(Ordering::Acquire) == 0
        {
          if idle_stale {
            *stats.state.write() = WorkerState::Exiting;
            routing.generation += 1;
          }
          return Ok(());
        }
      }
      changed.await;
    }
  }

  /// Retain a dispatch generation alongside its frontend admission policies.
  pub fn dispatcher(self: &Arc<Self>) -> Arc<dyn RequestDispatcher> {
    Arc::new(GenerationDispatcher {
      pool: self.clone(),
      generation: self.routing.read().dispatch_generation.clone(),
    })
  }

  /// Publish one matched ingress and execution generation. Multi-worker configurations
  /// must finish their rollout before one source can be treated as authoritative.
  pub async fn reload(
    self: &Arc<Self>,
    frontend: &FrontendReloadHandle,
    plan: GatewayPlan,
    service: &tokn_config::v2::ServiceSettings,
    revision: &str,
  ) -> Result<ReloadReport, ReloadError> {
    let _update = self.update_lock.lock().await;
    let (worker, owner, generation) = {
      let routing = self.routing.read();
      if routing.workers.len() != 1
        || routing.ab_test.is_some()
        || routing.total_weight == 0
        || *routing.stats[0].state.read() != WorkerState::Current
      {
        return Err(ReloadError::Conflict(
          "configuration reload requires one current worker and no rollout".into(),
        ));
      }
      (routing.workers[0].clone(), routing.stats[0].clone(), routing.generation)
    };
    if owner.generation.read().is_none() {
      return Err(ReloadError::RestartRequired(
        "the active worker does not support configuration reload".into(),
      ));
    }
    let mut expected = WorkerInfo::new(&plan, "frontend").map_err(invalid)?;
    let lease = GenerationLease::prepare(&worker.socket_path, revision).await?;
    if lease.frontend_policy.is_none()
      && plan
        .listeners()
        .values()
        .any(|listener| matches!(listener, ListenerPlan::ForwardProxy(_)))
    {
      return Err(ReloadError::RestartRequired(
        "upgrade the active worker to a build that supports CONNECT policy reload before retrying".into(),
      ));
    }
    if let Some(admission) = lease.frontend_policy.as_ref().and_then(|policy| policy.api_admission()) {
      expected.api_admission = admission.to_vec();
    }
    // Independently verify the runtime that will execute the newly admitted requests.
    verify_generation(&worker, &expected, Some(&lease))
      .await
      .map_err(invalid)?;
    let next = Arc::new(DispatchGeneration::default());
    let dispatcher = Arc::new(GenerationDispatcher {
      pool: self.clone(),
      generation: next.clone(),
    });
    let prepared = frontend.prepare_with_policy(&plan, service, dispatcher, lease.frontend_policy.as_ref())?;
    let report = {
      let mut routing = self.routing.write();
      if routing.generation != generation {
        return Err(ReloadError::Conflict(
          "worker changed during configuration reload, retry the request".into(),
        ));
      }
      // An upload may still be reading its body, before it has a worker request lease.
      // Its frozen dispatcher keeps this worker from retiring during that interval.
      owner.admission_generations.fetch_add(1, Ordering::Relaxed);
      let previous = &routing.dispatch_generation;
      let old_lease = owner
        .generation
        .write()
        .replace(lease.clone())
        .expect("reloadable worker holds a generation lease");
      previous
        .frozen
        .set(FrozenWorker {
          endpoint: worker,
          owner,
          lease: old_lease,
        })
        .unwrap_or_else(|_| unreachable!("only the current generation can be frozen"));
      routing.dispatch_generation = next;
      routing.config_generation += 1;
      routing.generation += 1;
      *self.expected.write() = Some(expected);
      prepared.publish();
      ReloadReport {
        status: "reloaded",
        generation: routing.config_generation,
        accounts: lease.accounts,
      }
    };
    if let Err(error) = lease.activate().await {
      tracing::warn!(%error, generation = report.generation, "worker activation was not confirmed");
      return Err(ReloadError::ActivationUnconfirmed {
        generation: report.generation,
      });
    }
    Ok(report)
  }

  #[cfg(test)]
  fn select(&self) -> Result<(WorkerEndpoint, RequestLease)> {
    let current = self.routing.read().dispatch_generation.clone();
    self.select_generation(&current)
  }

  fn select_generation(&self, generation: &DispatchGeneration) -> Result<(WorkerEndpoint, RequestLease)> {
    // Synchronize the generation freeze with request admission and worker draining.
    let routing = self.routing.read();
    let (worker, stats, target) = if let Some(frozen) = generation.frozen.get() {
      (&frozen.endpoint, &frozen.owner, Some(frozen.lease.clone()))
    } else {
      anyhow::ensure!(
        routing.total_weight > 0,
        "frontend has no active worker; run tokn-gateway worker start"
      );
      let mut slot = self.next.fetch_add(1, Ordering::Relaxed) % routing.total_weight;
      let index = routing
        .weights
        .iter()
        .position(|weight| {
          if slot < u64::from(*weight) {
            true
          } else {
            slot -= u64::from(*weight);
            false
          }
        })
        .expect("validated worker weights cover every slot");
      (
        &routing.workers[index],
        &routing.stats[index],
        routing.stats[index].generation.read().clone(),
      )
    };
    stats.in_flight.fetch_add(1, Ordering::Relaxed);
    stats.requests.fetch_add(1, Ordering::Relaxed);
    Ok((
      worker.clone(),
      RequestLease {
        stats: stats.clone(),
        generation: target,
        started: Instant::now(),
        finished: false,
      },
    ))
  }
}

async fn verify_and_pin(
  worker: &WorkerEndpoint,
  expected: &WorkerInfo,
  existing: Option<Arc<GenerationLease>>,
) -> Result<(WorkerInfo, Option<Arc<GenerationLease>>)> {
  let (info, supports_leases) = verify_generation(worker, expected, existing.as_deref()).await?;
  if existing.is_some() || !supports_leases {
    return Ok((info, existing));
  }
  // Check what the pin actually obtained in case another frontend published a
  // new default between discovery and the lease handshake.
  let lease = GenerationLease::pin_current(&worker.socket_path).await?;
  let (info, _) = verify_generation(worker, expected, Some(&lease)).await?;
  Ok((info, Some(lease)))
}

async fn verify_generation(
  worker: &WorkerEndpoint,
  expected: &WorkerInfo,
  lease: Option<&GenerationLease>,
) -> Result<(WorkerInfo, bool)> {
  let mut request = Request::get(READY_PATH);
  if let Some(lease) = lease {
    request = request.header(GENERATION_HEADER, &lease.id);
  }
  let request = request.body(Body::empty())?;
  let response = tokio::time::timeout(CONNECT_TIMEOUT, exchange(&worker.socket_path, request))
    .await
    .context("worker readiness timed out")??;
  anyhow::ensure!(
    response.status().is_success(),
    "worker '{}' is not ready",
    worker.worker_id
  );
  let supports_leases = response
    .headers()
    .get(LEASE_CAPABILITY)
    .is_some_and(|value| value == "1");
  let body = tokio::time::timeout(CONNECT_TIMEOUT, axum::body::to_bytes(response.into_body(), 64 * 1024)).await??;
  let info: WorkerInfo = serde_json::from_slice(&body)?;
  anyhow::ensure!(
    info.protocol_version == PROTOCOL_VERSION,
    "worker '{}' has incompatible IPC protocol",
    worker.worker_id
  );
  for listener in &expected.listeners {
    anyhow::ensure!(
      info.listeners.contains(listener),
      "worker '{}' is missing compatible listener '{}'",
      worker.worker_id,
      listener.listener_id
    );
  }
  anyhow::ensure!(
    info.api_admission == expected.api_admission,
    "worker '{}' has incompatible API admission policy",
    worker.worker_id
  );
  tracing::info!(worker_id = %worker.worker_id, version = %info.version, "gateway worker ready");
  Ok((info, supports_leases))
}

#[async_trait]
impl RoutingControl for WorkerPool {
  fn status(&self) -> RoutingReport {
    let mut routing = self.routing.write();
    let now = Instant::now();
    routing.advance_ab_test(now);
    routing.report(now)
  }

  async fn update_weights(&self, weights: BTreeMap<String, u32>) -> Result<RoutingReport> {
    let _update = self.update_lock.lock().await;
    let (workers, stats, generation) = {
      let routing = self.routing.read();
      (routing.workers.clone(), routing.stats.clone(), routing.generation)
    };
    anyhow::ensure!(
      weights.len() == workers.len(),
      "weights must include every configured worker exactly once"
    );
    let values = workers
      .iter()
      .map(|worker| {
        weights
          .get(&worker.worker_id)
          .copied()
          .with_context(|| format!("missing weight for worker '{}'", worker.worker_id))
      })
      .collect::<Result<Vec<_>>>()?;
    let total_weight = values.iter().map(|value| u64::from(*value)).sum::<u64>();
    anyhow::ensure!(total_weight > 0, "at least one worker must have a positive weight");
    let expected = self
      .expected
      .read()
      .clone()
      .context("initial worker readiness has not been checked")?;
    for (index, (worker, weight)) in workers.iter().zip(&values).enumerate() {
      if *weight > 0 {
        anyhow::ensure!(*stats[index].state.read() != WorkerState::Exiting, "worker is exiting");
        let lease = stats[index].generation.read().clone();
        let (info, _) = verify_generation(worker, &expected, lease.as_deref()).await?;
        *stats[index].version.write() = Some(info.version);
      }
    }
    {
      let mut routing = self.routing.write();
      anyhow::ensure!(
        routing.generation == generation,
        "workers changed during readiness checks; retry the weight update"
      );
      routing.ab_test = None;
      routing.weights = values;
      routing.total_weight = total_weight;
      routing.advance_main();
      routing.generation += 1;
      for stats in &routing.stats {
        stats.changed.notify_waiters();
      }
    }
    let report = self.status();
    tracing::info!(
      generation = report.generation,
      ?weights,
      "worker request weights updated"
    );
    Ok(report)
  }
}

struct RequestLease {
  generation: Option<Arc<GenerationLease>>,
  stats: Arc<WorkerStats>,
  started: Instant,
  finished: bool,
}

impl RequestLease {
  fn finish(&mut self) {
    if !self.finished {
      self.finished = true;
      self.stats.completed.fetch_add(1, Ordering::Relaxed);
      self
        .stats
        .duration_ms_total
        .fetch_add(self.started.elapsed().as_millis() as u64, Ordering::Relaxed);
      self.stats.in_flight.fetch_sub(1, Ordering::Release);
      self.stats.changed.notify_waiters();
    }
  }
}

impl Drop for RequestLease {
  fn drop(&mut self) {
    if !self.finished {
      self.stats.cancelled.fetch_add(1, Ordering::Relaxed);
      self
        .stats
        .duration_ms_total
        .fetch_add(self.started.elapsed().as_millis() as u64, Ordering::Relaxed);
      self.stats.in_flight.fetch_sub(1, Ordering::Release);
      self.stats.changed.notify_waiters();
    }
  }
}

struct TrackedBody {
  body: Body,
  lease: RequestLease,
}

impl http_body::Body for TrackedBody {
  type Data = bytes::Bytes;
  type Error = axum::Error;
  fn poll_frame(
    mut self: Pin<&mut Self>,
    cx: &mut TaskContext<'_>,
  ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
    let result = Pin::new(&mut self.body).poll_frame(cx);
    match &result {
      Poll::Ready(Some(Err(_))) => {
        self.lease.stats.transport_errors.fetch_add(1, Ordering::Relaxed);
      }
      Poll::Ready(None) => self.lease.finish(),
      Poll::Ready(Some(Ok(_))) if self.body.is_end_stream() => self.lease.finish(),
      _ => {}
    }
    result
  }
  fn is_end_stream(&self) -> bool {
    self.body.is_end_stream()
  }
  fn size_hint(&self) -> SizeHint {
    self.body.size_hint()
  }
}

#[async_trait]
impl RequestDispatcher for WorkerPool {
  async fn dispatch(&self, context: DispatchContext, request: Request) -> Result<Response> {
    let current = self.routing.read().dispatch_generation.clone();
    self.dispatch_generation(&current, context, request).await
  }
}

#[async_trait]
impl RequestDispatcher for GenerationDispatcher {
  async fn dispatch(&self, context: DispatchContext, request: Request) -> Result<Response> {
    self.pool.dispatch_generation(&self.generation, context, request).await
  }
}

impl WorkerPool {
  async fn dispatch_generation(
    &self,
    generation: &DispatchGeneration,
    context: DispatchContext,
    mut request: Request,
  ) -> Result<Response> {
    let (worker, mut lease) = self.select_generation(generation)?;
    let request_id = request
      .headers()
      .get("x-request-id")
      .and_then(|value| value.to_str().ok())
      .unwrap_or("");
    tracing::debug!(worker_id = %worker.worker_id, %request_id, "dispatching request to worker");
    let wire = WireContext::new(context, request.uri().to_string());
    let metadata = STANDARD.encode(serde_json::to_vec(&wire)?);
    anyhow::ensure!(
      metadata.len() <= MAX_CONTEXT_BYTES,
      "IPC admission context exceeds limit"
    );
    strip_internal_headers(request.headers_mut());
    let request_id = request.headers().get("x-request-id").cloned();
    strip_connection_headers(request.headers_mut())?;
    if let Some(request_id) = request_id {
      request.headers_mut().insert("x-request-id", request_id);
    }
    request
      .headers_mut()
      .insert(CONTEXT_HEADER, HeaderValue::from_str(&metadata)?);
    if let Some(candidate) = &lease.generation {
      request
        .headers_mut()
        .insert(GENERATION_HEADER, HeaderValue::from_str(&candidate.id)?);
    }
    *request.uri_mut() = "/_tokn/dispatch".parse()?;
    let mut response = match exchange(&worker.socket_path, request).await {
      Ok(response) => response,
      Err(error) => {
        lease.stats.transport_errors.fetch_add(1, Ordering::Relaxed);
        return Err(error).with_context(|| format!("dispatch to worker '{}'", worker.worker_id));
      }
    };
    lease
      .stats
      .response_headers_ms_total
      .fetch_add(lease.started.elapsed().as_millis() as u64, Ordering::Relaxed);
    if response.status().is_client_error() || response.status().is_server_error() {
      lease.stats.http_errors.fetch_add(1, Ordering::Relaxed);
    }
    strip_internal_headers(response.headers_mut());
    strip_connection_headers(response.headers_mut())?;
    let (parts, body) = response.into_parts();
    if http_body::Body::is_end_stream(&body) {
      lease.finish();
    }
    Ok(Response::from_parts(parts, Body::new(TrackedBody { body, lease })))
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::routing::RolloutStage;
  use std::time::Duration;
  const AB_TEST_DURATION: Duration = Duration::from_secs(24 * 60 * 60);

  fn experiment(started: Instant) -> AbTest {
    AbTest {
      baseline_worker_id: "old".into(),
      worker_id: "new".into(),
      started,
      policy: RolloutPolicy {
        initial_percent: 10,
        stages: vec![RolloutStage {
          duration_seconds: AB_TEST_DURATION.as_secs(),
          traffic_percent: 90,
        }],
        completion_percent: 100,
      },
      duration_seconds: AB_TEST_DURATION.as_secs(),
    }
  }

  #[test]
  fn ramp_is_linear_and_caps_at_twenty_four_hours() {
    let start = Instant::now();
    let ramp = experiment(start);
    for (seconds, percent, complete) in [
      (0, 10, false),
      (6 * 3600, 30, false),
      (12 * 3600, 50, false),
      (24 * 3600 - 1, 89, false),
      (24 * 3600, 100, true),
      (48 * 3600, 100, true),
    ] {
      let status = ramp.status(start + Duration::from_secs(seconds));
      assert_eq!(status.traffic_percent, percent);
      assert_eq!(status.elapsed_seconds == status.duration_seconds, complete);
      assert!(status.elapsed_seconds <= status.duration_seconds);
    }
  }

  #[test]
  fn policies_support_longer_rollouts_holds_and_decreasing_traffic() {
    let start = Instant::now();
    let mut ramp = experiment(start);
    ramp.policy = RolloutPolicy {
      initial_percent: 10,
      stages: vec![
        RolloutStage {
          duration_seconds: 36 * 3600,
          traffic_percent: 50,
        },
        RolloutStage {
          duration_seconds: 36 * 3600,
          traffic_percent: 90,
        },
      ],
      completion_percent: 100,
    };
    ramp.duration_seconds = ramp.policy.validate().unwrap();
    for (hours, percent) in [(0, 10), (18, 30), (36, 50), (54, 70), (72, 100), (100, 100)] {
      assert_eq!(ramp.progress(start + Duration::from_secs(hours * 3600)).1, percent);
    }
    ramp.policy = RolloutPolicy {
      initial_percent: 60,
      stages: vec![
        RolloutStage {
          duration_seconds: 3600,
          traffic_percent: 60,
        },
        RolloutStage {
          duration_seconds: 2 * 3600,
          traffic_percent: 20,
        },
      ],
      completion_percent: 0,
    };
    ramp.duration_seconds = ramp.policy.validate().unwrap();
    assert_eq!(ramp.progress(start + Duration::from_secs(1800)).1, 60);
    assert_eq!(ramp.progress(start + Duration::from_secs(2 * 3600)).1, 40);
    assert_eq!(ramp.progress(start + Duration::from_secs(3 * 3600)).1, 0);
  }

  #[test]
  fn invalid_policies_are_rejected() {
    let valid = experiment(Instant::now()).policy;
    for invalid in [
      RolloutPolicy {
        initial_percent: 0,
        ..valid.clone()
      },
      RolloutPolicy {
        completion_percent: 101,
        ..valid.clone()
      },
      RolloutPolicy {
        stages: vec![],
        ..valid.clone()
      },
      RolloutPolicy {
        stages: vec![RolloutStage {
          duration_seconds: 0,
          traffic_percent: 50,
        }],
        ..valid.clone()
      },
      RolloutPolicy {
        stages: vec![RolloutStage {
          duration_seconds: 1,
          traffic_percent: 100,
        }],
        ..valid.clone()
      },
      RolloutPolicy {
        stages: vec![
          RolloutStage {
            duration_seconds: u64::MAX,
            traffic_percent: 50,
          },
          RolloutStage {
            duration_seconds: 1,
            traffic_percent: 90,
          },
        ],
        ..valid
      },
    ] {
      assert!(invalid.validate().is_err());
    }
  }

  #[test]
  fn completion_can_keep_a_split_or_return_traffic_to_the_baseline() {
    for (percent, main) in [(90, "new"), (0, "old")] {
      let start = Instant::now();
      let pool = WorkerPool::new(vec![
        WorkerEndpoint {
          worker_id: "old".into(),
          socket_path: "/tmp/old.sock".into(),
          weight: 90,
        },
        WorkerEndpoint {
          worker_id: "new".into(),
          socket_path: "/tmp/new.sock".into(),
          weight: 10,
        },
      ])
      .unwrap();
      let mut rollout = experiment(start);
      rollout.policy.completion_percent = percent;
      {
        let mut routing = pool.routing.write();
        routing.main_worker_id = Some("new".into());
        *routing.stats[0].state.write() = WorkerState::Stale;
        *routing.stats[1].state.write() = WorkerState::Current;
        routing.ab_test = Some(rollout);
        routing.advance_ab_test(start + AB_TEST_DURATION);
        assert!(routing.ab_test.is_none());
        assert_eq!(routing.main_worker_id.as_deref(), Some(main));
        assert_eq!(routing.weights, vec![100 - percent, percent]);
      }
      let mut counts = [0, 0];
      for _ in 0..100 {
        let (worker, mut lease) = pool.select().unwrap();
        counts[usize::from(worker.worker_id == "new")] += 1;
        lease.finish();
      }
      assert_eq!(counts, [100 - percent, percent]);
    }
  }

  #[test]
  fn completion_routes_every_request_to_new_worker_and_preserves_old_lease() {
    let start = Instant::now();
    let pool = WorkerPool::new(vec![
      WorkerEndpoint {
        worker_id: "old".into(),
        socket_path: "/tmp/old.sock".into(),
        weight: 90,
      },
      WorkerEndpoint {
        worker_id: "new".into(),
        socket_path: "/tmp/new.sock".into(),
        weight: 10,
      },
    ])
    .unwrap();
    pool.routing.write().ab_test = Some(experiment(start));
    let (_, mut pending) = pool.select().unwrap();
    for (elapsed, expected) in [(Duration::ZERO, [90, 10]), (AB_TEST_DURATION / 2, [50, 50])] {
      pool.routing.write().advance_ab_test(start + elapsed);
      let mut counts = [0, 0];
      for _ in 0..100 {
        let (worker, mut lease) = pool.select().unwrap();
        counts[usize::from(worker.worker_id == "new")] += 1;
        lease.finish();
      }
      assert_eq!(counts, expected);
    }
    let generation = pool.routing.read().generation;
    pool.routing.write().advance_ab_test(start + AB_TEST_DURATION);
    assert!(pool.status().ab_test.is_none());
    assert_eq!(pool.status().workers[0].in_flight, 1);
    assert_eq!(pool.status().workers[0].weight, 0);
    assert!(!pool.routing.read().stats[0].keep_alive.load(Ordering::Acquire));
    for _ in 0..100 {
      let (worker, mut lease) = pool.select().unwrap();
      assert_eq!(worker.worker_id, "new");
      lease.finish();
    }
    pending.finish();
    assert_eq!(pool.status().workers[0].in_flight, 0);
    pool.routing.write().advance_ab_test(start + AB_TEST_DURATION * 2);
    assert_eq!(pool.status().generation, generation + 1);
  }
}
