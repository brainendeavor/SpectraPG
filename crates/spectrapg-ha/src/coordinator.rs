use crate::config::{HaConfig, HaMode, extract_host_port, redact_url_credentials};
use crate::prober::{NodeProbeResult, TopologyProber};
use crate::types::{
    ActiveUpstream, FailoverReason, HaState, HaWaitError, NodeHealth, NodeRole, TopologySnapshot,
};
use arc_swap::ArcSwap;
use chrono::Utc;
use parking_lot::Mutex;
use spectrapg_diagnostics::{PG_HA_0002, PG_HA_0003, PG_HA_0004, PG_HA_0006};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, watch};

fn now_ms() -> u64 {
    Utc::now().timestamp_millis().max(0) as u64
}

/// Per-database isolated High-Availability Upstream Coordinator.
///
/// Manages background topology probing, reactive failover triggers, the zero-drop switchover
/// hold gate, double-verified primary promotion (`PG-HA-0004`), and Prometheus metrics.
pub struct HaCoordinator {
    database: String,
    config: HaConfig,
    prober: Arc<dyn TopologyProber>,
    active_primary: Arc<ArcSwap<ActiveUpstream>>,
    topology: Arc<ArcSwap<TopologySnapshot>>,
    state_tx: watch::Sender<HaState>,
    primary_url_tx: watch::Sender<String>,
    reprobe_notify: Arc<Notify>,
    probe_done_notify: Arc<Notify>,
    generation: AtomicU64,
    switchover_count: AtomicU64,
    last_switchover_ms: AtomicU64,
    has_switchover: AtomicU64,
    held_transactions: AtomicUsize,
    split_brain_rejections: AtomicU64,
    switchover_started_at: Mutex<Option<Instant>>,
    switchover_reasons: Mutex<BTreeMap<&'static str, u64>>,
    node_failures: Mutex<Vec<u32>>,
    shutdown_tx: watch::Sender<bool>,
}

impl HaCoordinator {
    /// Creates and spawns a per-database isolated `HaCoordinator` background loop.
    pub fn spawn(
        database: impl Into<String>,
        config: HaConfig,
        prober: Arc<dyn TopologyProber>,
    ) -> Arc<Self> {
        let db = database.into();
        let initial_url = config.upstreams.first().cloned().unwrap_or_default();
        let initial_host_port = extract_host_port(&initial_url);

        let initial_upstream = ActiveUpstream {
            index: 0,
            generation: 1,
            url: initial_url.clone(),
            host_port: initial_host_port.clone(),
        };

        let initial_nodes: Vec<NodeHealth> = config
            .upstreams
            .iter()
            .enumerate()
            .map(|(i, u)| NodeHealth {
                index: i,
                node: extract_host_port(u),
                endpoint: redact_url_credentials(u),
                role: NodeRole::Unreachable {
                    reason: "initializing".to_string(),
                },
                last_checked_at_ms: 0,
                rtt_ms: None,
                patroni_state: None,
                timeline: None,
                consecutive_failures: 0,
            })
            .collect();

        // Start in Switching until first probe confirms the true writable Primary, unless
        // single-upstream or immediate probe promotes it within milliseconds.
        let initial_state = HaState::Switching {
            started_at_ms: now_ms(),
            previous_primary_idx: None,
            generation: 1,
        };

        let initial_snapshot = TopologySnapshot {
            database: db.clone(),
            mode: config.mode.as_str().to_string(),
            ha_state: initial_state.clone(),
            active_primary: None,
            active_primary_index: None,
            upstream_generation: 1,
            switchover_count: 0,
            last_switchover_ms: None,
            held_transactions: 0,
            split_brain_rejections: 0,
            nodes: initial_nodes,
        };

        let (state_tx, _) = watch::channel(initial_state);
        let (primary_url_tx, _) = watch::channel(initial_url);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let node_count = config.upstreams.len();

        let coord = Arc::new(Self {
            database: db,
            config,
            prober,
            active_primary: Arc::new(ArcSwap::from_pointee(initial_upstream)),
            topology: Arc::new(ArcSwap::from_pointee(initial_snapshot)),
            state_tx,
            primary_url_tx,
            reprobe_notify: Arc::new(Notify::new()),
            probe_done_notify: Arc::new(Notify::new()),
            generation: AtomicU64::new(1),
            switchover_count: AtomicU64::new(0),
            last_switchover_ms: AtomicU64::new(0),
            has_switchover: AtomicU64::new(0),
            held_transactions: AtomicUsize::new(0),
            split_brain_rejections: AtomicU64::new(0),
            switchover_started_at: Mutex::new(None),
            switchover_reasons: Mutex::new(BTreeMap::new()),
            node_failures: Mutex::new(vec![0u32; node_count]),
            shutdown_tx,
        });

        let bg = coord.clone();
        tokio::spawn(async move {
            bg.run_background_loop(shutdown_rx).await;
        });

        coord
    }

    pub fn database(&self) -> &str {
        &self.database
    }

    pub fn config(&self) -> &HaConfig {
        &self.config
    }

    pub fn current_state(&self) -> HaState {
        self.state_tx.borrow().clone()
    }

    pub fn current_generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Lock-free hot-path load of the active primary endpoint.
    #[inline]
    pub fn active_primary(&self) -> Arc<ActiveUpstream> {
        self.active_primary.load_full()
    }

    pub fn subscribe_state(&self) -> watch::Receiver<HaState> {
        self.state_tx.subscribe()
    }

    pub fn subscribe_primary_url(&self) -> watch::Receiver<String> {
        self.primary_url_tx.subscribe()
    }

    pub fn topology_snapshot(&self) -> TopologySnapshot {
        let mut snap = (*self.topology.load_full()).clone();
        snap.held_transactions = self.held_transactions.load(Ordering::Relaxed);
        snap.switchover_count = self.switchover_count.load(Ordering::Relaxed);
        snap.split_brain_rejections = self.split_brain_rejections.load(Ordering::Relaxed);
        snap.last_switchover_ms = if self.has_switchover.load(Ordering::Relaxed) > 0 {
            Some(self.last_switchover_ms.load(Ordering::Relaxed))
        } else {
            None
        };
        snap
    }

    pub fn held_transactions(&self) -> usize {
        self.held_transactions.load(Ordering::Relaxed)
    }

    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send_replace(true);
        self.reprobe_notify.notify_waiters();
    }

    /// Reactive fast-path trigger called immediately when a client hits upstream TCP reset/EOF
    /// or PostgreSQL SQLSTATE `25006` (`read_only_sql_transaction`) / `57P01` (`admin_shutdown`).
    pub fn trigger_reactive_failover(&self, reason: FailoverReason) {
        let cur = self.state_tx.borrow().clone();
        if let HaState::Healthy { primary_idx, .. } = cur {
            let new_gen = self.generation.fetch_add(1, Ordering::AcqRel) + 1;
            let switching = HaState::Switching {
                started_at_ms: now_ms(),
                previous_primary_idx: Some(primary_idx),
                generation: new_gen,
            };
            *self.switchover_started_at.lock() = Some(Instant::now());
            *self.switchover_reasons.lock().entry(reason.as_str()).or_insert(0) += 1;
            let _ = self.state_tx.send_replace(switching.clone());
            self.update_snapshot_state(switching, None, None, new_gen);
            log::warn!(
                "[db={}] [{}] Primary switchover initiated (reason={}, prev_idx={}, gen={})",
                self.database,
                PG_HA_0002.code,
                reason.as_str(),
                primary_idx,
                new_gen
            );
        }
        self.reprobe_notify.notify_one();
    }

    /// Forces an immediate topology probe cycle and waits for its completion (used by `POST /api/v1/ha/reprobe`).
    pub async fn trigger_immediate_probe(&self) -> TopologySnapshot {
        let notified = self.probe_done_notify.notified();
        self.reprobe_notify.notify_one();
        let wait_limit = Duration::from_millis((self.config.probe_timeout_ms * 2).max(2_000));
        let _ = tokio::time::timeout(wait_limit, notified).await;
        self.topology_snapshot()
    }

    /// Zero-drop switchover hold gate called by `TransactionPool::checkout_backend`.
    ///
    /// - Fast path: if `HaState::Healthy`, returns immediately with zero allocation.
    /// - Switchover path: waits on `state_rx.changed()` up to `failover_hold_timeout_ms`.
    /// - Timeout path: logs `PG-HA-0003` and returns `HaWaitError::FailoverTimeout` (mapped to SQLSTATE `57P03`).
    pub async fn wait_for_healthy_primary(&self) -> Result<(Arc<ActiveUpstream>, u64), HaWaitError> {
        if let HaState::Healthy { generation, .. } = *self.state_tx.borrow() {
            return Ok((self.active_primary.load_full(), generation));
        }

        struct HeldGuard<'a>(&'a AtomicUsize);
        impl Drop for HeldGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Relaxed);
            }
        }
        self.held_transactions.fetch_add(1, Ordering::Relaxed);
        let _guard = HeldGuard(&self.held_transactions);

        let mut rx = self.state_tx.subscribe();
        let timeout_ms = self.config.failover_hold_timeout_ms;
        let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);

        loop {
            if let HaState::Healthy { generation, .. } = *rx.borrow_and_update() {
                return Ok((self.active_primary.load_full(), generation));
            }
            match tokio::time::timeout_at(deadline, rx.changed()).await {
                Ok(Ok(())) => continue,
                Ok(Err(_)) => return Err(HaWaitError::CoordinatorClosed),
                Err(_) => {
                    log::error!(
                        "[db={}] [{}] Failover hold timeout exceeded ({}ms); no writable primary available",
                        self.database,
                        PG_HA_0003.code,
                        timeout_ms
                    );
                    return Err(HaWaitError::FailoverTimeout { timeout_ms });
                }
            }
        }
    }

    /// Renders all 6 Prometheus HA metric families for this database slice.
    pub fn render_prometheus_metrics(&self) -> String {
        let snap = self.topology_snapshot();
        let db = escape_prom_label(&self.database);
        let mut out = String::with_capacity(1024);

        out.push_str(&format!(
            "spectrapg_ha_state{{database=\"{}\"}} {}\n",
            db,
            snap.ha_state.metric_value()
        ));

        {
            let reasons = self.switchover_reasons.lock();
            if reasons.is_empty() {
                out.push_str(&format!(
                    "spectrapg_ha_switchovers_total{{database=\"{}\",reason=\"none\"}} 0\n",
                    db
                ));
            } else {
                for (reason, count) in reasons.iter() {
                    out.push_str(&format!(
                        "spectrapg_ha_switchovers_total{{database=\"{}\",reason=\"{}\"}} {}\n",
                        db,
                        escape_prom_label(reason),
                        count
                    ));
                }
            }
        }

        let last_dur_secs = snap.last_switchover_ms.unwrap_or(0) as f64 / 1000.0;
        out.push_str(&format!(
            "spectrapg_ha_switchover_duration_seconds{{database=\"{}\"}} {:.6}\n",
            db, last_dur_secs
        ));
        out.push_str(&format!(
            "spectrapg_ha_held_transactions{{database=\"{}\"}} {}\n",
            db, snap.held_transactions
        ));

        for node in &snap.nodes {
            let n_label = escape_prom_label(&node.node);
            let r_label = node.role.label();
            let up_val = if node.role.is_up() { 1 } else { 0 };
            out.push_str(&format!(
                "spectrapg_ha_node_up{{database=\"{}\",node=\"{}\",role=\"{}\"}} {}\n",
                db, n_label, r_label, up_val
            ));
            if let Some(lag) = node.role.lag_bytes() {
                out.push_str(&format!(
                    "spectrapg_ha_replica_lag_bytes{{database=\"{}\",node=\"{}\"}} {}\n",
                    db, n_label, lag
                ));
            }
        }

        out
    }

    async fn run_background_loop(self: Arc<Self>, mut shutdown_rx: watch::Receiver<bool>) {
        // Perform immediate initial probe on startup
        self.run_single_probe_cycle().await;

        let poll_interval = Duration::from_millis(self.config.probe_interval_ms.max(25));
        let fast_switching_interval = Duration::from_millis(
            (self.config.probe_interval_ms / 4).clamp(25, 150),
        );

        loop {
            if *shutdown_rx.borrow() {
                return;
            }
            let wait_dur = match *self.state_tx.borrow() {
                HaState::Healthy { .. } => poll_interval,
                HaState::Switching { .. } | HaState::DegradedNoPrimary { .. } => {
                    fast_switching_interval
                }
            };

            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        return;
                    }
                }
                _ = self.reprobe_notify.notified() => {}
                _ = tokio::time::sleep(wait_dur) => {}
            }

            self.run_single_probe_cycle().await;
        }
    }

    async fn run_single_probe_cycle(&self) {
        let gen_before = self.generation.load(Ordering::Acquire);
        let probe_results = self.prober.probe_all().await;
        // If a reactive failover bumped `generation` while this probe was in flight,
        // discard the stale pre-failover results so we never overwrite `Switching` with
        // stale `Healthy(old_primary)` state.
        if self.generation.load(Ordering::Acquire) != gen_before {
            self.reprobe_notify.notify_one();
            return;
        }
        self.apply_probe_results(probe_results, gen_before).await;
        self.probe_done_notify.notify_waiters();
    }

    async fn apply_probe_results(&self, results: Vec<NodeProbeResult>, gen_before: u64) {
        let checked_at = now_ms();
        let cur_state = self.state_tx.borrow().clone();
        let mut nodes = Vec::with_capacity(self.config.upstreams.len());
        let mut candidate_primaries: Vec<usize> = Vec::new();
        let current_primary_failures: u32;

        {
            let mut failures_guard = self.node_failures.lock();
            if failures_guard.len() < self.config.upstreams.len() {
                failures_guard.resize(self.config.upstreams.len(), 0);
            }

            for (idx, url) in self.config.upstreams.iter().enumerate() {
                let maybe_res = results.iter().find(|r| r.index == idx);
                let (role, rtt_ms, patroni_state, timeline) = match maybe_res {
                    Some(r) => (
                        r.role.clone(),
                        r.rtt_ms,
                        r.patroni_state.clone(),
                        r.timeline,
                    ),
                    None => (
                        NodeRole::Unreachable {
                            reason: "probe omitted node".to_string(),
                        },
                        None,
                        None,
                        None,
                    ),
                };

                if matches!(role, NodeRole::Primary) {
                    failures_guard[idx] = 0;
                    candidate_primaries.push(idx);
                } else if matches!(role, NodeRole::Replica { .. }) {
                    failures_guard[idx] = 0;
                } else {
                    failures_guard[idx] = failures_guard[idx].saturating_add(1);
                }

                nodes.push(NodeHealth {
                    index: idx,
                    node: extract_host_port(url),
                    endpoint: redact_url_credentials(url),
                    role,
                    last_checked_at_ms: checked_at,
                    rtt_ms,
                    patroni_state,
                    timeline,
                    consecutive_failures: failures_guard[idx],
                });
            }

            current_primary_failures = cur_state
                .primary_idx()
                .and_then(|i| failures_guard.get(i).copied())
                .unwrap_or(0);
        }

        // Select verified writable Primary from candidates (preferring current primary if still valid,
        // otherwise first candidate in config order that passes `verify_writable_primary`).
        let mut verified_primary: Option<usize> = None;
        if let Some(cur_idx) = cur_state.primary_idx() {
            if candidate_primaries.contains(&cur_idx) {
                verified_primary = Some(cur_idx);
            }
        }

        if verified_primary.is_none() {
            for &cand_idx in &candidate_primaries {
                let Some(url) = self.config.upstreams.get(cand_idx) else {
                    continue;
                };
                match self.prober.verify_writable_primary(url).await {
                    Ok(true) => {
                        verified_primary = Some(cand_idx);
                        break;
                    }
                    Ok(false) => {
                        self.split_brain_rejections.fetch_add(1, Ordering::Relaxed);
                        log::warn!(
                            "[db={}] [{}] Split-brain guard triggered: candidate {} reported Primary by probe but pg_is_in_recovery()=true or transaction_read_only=on; refusing write routing",
                            self.database,
                            PG_HA_0004.code,
                            extract_host_port(url)
                        );
                        if let Some(nh) = nodes.get_mut(cand_idx) {
                            nh.role = NodeRole::Replica { lag_bytes: None };
                        }
                    }
                    Err(e) => {
                        log::warn!(
                            "[db={}] Writable primary verification failed for {}: {}",
                            self.database,
                            extract_host_port(url),
                            e
                        );
                        if let Some(nh) = nodes.get_mut(cand_idx) {
                            nh.role = NodeRole::Unreachable {
                                reason: format!("writability check failed: {}", e),
                            };
                        }
                    }
                }
            }
        }

        // Re-check generation after async `verify_writable_primary` calls to ensure a
        // reactive failover triggered mid-verification is never clobbered by stale results.
        if self.generation.load(Ordering::Acquire) != gen_before {
            self.reprobe_notify.notify_one();
            return;
        }
        let cur_state = self.state_tx.borrow().clone();

        // State machine transitions
        let next_state = match (cur_state.clone(), verified_primary) {
            (HaState::Healthy { primary_idx, generation }, Some(new_idx))
                if primary_idx == new_idx =>
            {
                HaState::Healthy {
                    primary_idx,
                    generation,
                }
            }

            (HaState::Healthy { primary_idx, .. }, Some(new_idx)) => {
                // Direct primary change detected on poll
                let reason = self.poll_failover_reason();
                *self.switchover_reasons.lock().entry(reason.as_str()).or_insert(0) += 1;
                let new_gen = self.generation.fetch_add(1, Ordering::AcqRel) + 1;
                self.promote_primary(new_idx, new_gen, Some(primary_idx), Some(reason));
                HaState::Healthy {
                    primary_idx: new_idx,
                    generation: new_gen,
                }
            }

            (HaState::Healthy { primary_idx, generation }, None) => {
                // Check if current primary has been demoted to replica or exceeded unhealthy_threshold
                let is_demoted_replica = nodes
                    .get(primary_idx)
                    .map(|n| matches!(n.role, NodeRole::Replica { .. }))
                    .unwrap_or(false);
                if is_demoted_replica || current_primary_failures >= self.config.unhealthy_threshold {
                    let reason = self.poll_failover_reason();
                    *self.switchover_reasons.lock().entry(reason.as_str()).or_insert(0) += 1;
                    let new_gen = self.generation.fetch_add(1, Ordering::AcqRel) + 1;
                    *self.switchover_started_at.lock() = Some(Instant::now());
                    log::warn!(
                        "[db={}] [{}] Primary switchover initiated (reason={}, prev_idx={}, gen={})",
                        self.database,
                        PG_HA_0002.code,
                        reason.as_str(),
                        primary_idx,
                        new_gen
                    );
                    HaState::Switching {
                        started_at_ms: checked_at,
                        previous_primary_idx: Some(primary_idx),
                        generation: new_gen,
                    }
                } else {
                    HaState::Healthy {
                        primary_idx,
                        generation,
                    }
                }
            }

            (
                HaState::Switching {
                    previous_primary_idx,
                    ..
                },
                Some(new_idx),
            ) => {
                let new_gen = if previous_primary_idx.is_none() {
                    self.generation.load(Ordering::Acquire)
                } else {
                    self.generation.fetch_add(1, Ordering::AcqRel) + 1
                };
                self.promote_primary(new_idx, new_gen, previous_primary_idx, None);
                HaState::Healthy {
                    primary_idx: new_idx,
                    generation: new_gen,
                }
            }

            (
                HaState::Switching {
                    started_at_ms,
                    previous_primary_idx,
                    generation,
                },
                None,
            ) => {
                if checked_at.saturating_sub(started_at_ms) >= self.config.failover_hold_timeout_ms {
                    HaState::DegradedNoPrimary {
                        since_ms: checked_at,
                        generation,
                    }
                } else {
                    HaState::Switching {
                        started_at_ms,
                        previous_primary_idx,
                        generation,
                    }
                }
            }

            (HaState::DegradedNoPrimary { .. }, Some(new_idx)) => {
                let new_gen = self.generation.fetch_add(1, Ordering::AcqRel) + 1;
                self.promote_primary(new_idx, new_gen, None, None);
                HaState::Healthy {
                    primary_idx: new_idx,
                    generation: new_gen,
                }
            }

            (HaState::DegradedNoPrimary { since_ms, generation }, None) => {
                HaState::DegradedNoPrimary {
                    since_ms,
                    generation,
                }
            }
        };

        let active_primary_str = next_state
            .primary_idx()
            .and_then(|i| self.config.upstreams.get(i))
            .map(|u| extract_host_port(u));

        let snapshot = TopologySnapshot {
            database: self.database.clone(),
            mode: self.config.mode.as_str().to_string(),
            ha_state: next_state.clone(),
            active_primary: active_primary_str,
            active_primary_index: next_state.primary_idx(),
            upstream_generation: next_state.generation(),
            switchover_count: self.switchover_count.load(Ordering::Relaxed),
            last_switchover_ms: if self.has_switchover.load(Ordering::Relaxed) > 0 {
                Some(self.last_switchover_ms.load(Ordering::Relaxed))
            } else {
                None
            },
            held_transactions: self.held_transactions.load(Ordering::Relaxed),
            split_brain_rejections: self.split_brain_rejections.load(Ordering::Relaxed),
            nodes,
        };

        self.topology.store(Arc::new(snapshot));
        if next_state != cur_state {
            let _ = self.state_tx.send_replace(next_state);
        }
    }

    fn promote_primary(
        &self,
        new_idx: usize,
        new_gen: u64,
        previous_idx: Option<usize>,
        direct_reason: Option<FailoverReason>,
    ) {
        let Some(url) = self.config.upstreams.get(new_idx).cloned() else {
            return;
        };
        let host_port = extract_host_port(&url);
        let prev_host = previous_idx
            .and_then(|i| self.config.upstreams.get(i))
            .map(|u| extract_host_port(u));

        self.active_primary.store(Arc::new(ActiveUpstream {
            index: new_idx,
            generation: new_gen,
            url: url.clone(),
            host_port: host_port.clone(),
        }));
        let _ = self.primary_url_tx.send_replace(url);

        let elapsed_ms = self
            .switchover_started_at
            .lock()
            .take()
            .map(|inst| inst.elapsed().as_millis() as u64);

        // Count real switchovers (skip the very first startup discovery when previous_idx is None and no switchover timer was armed)
        let is_real_switchover = previous_idx.is_some() || elapsed_ms.is_some();
        if is_real_switchover {
            let dur = elapsed_ms.unwrap_or(0);
            self.switchover_count.fetch_add(1, Ordering::Relaxed);
            self.last_switchover_ms.store(dur, Ordering::Relaxed);
            self.has_switchover.store(1, Ordering::Relaxed);
            let held = self.held_transactions.load(Ordering::Relaxed);
            if let Some(r) = direct_reason {
                log::info!(
                    "[db={}] [{}] Primary switchover initiated ({} -> {}, reason={}, gen={})",
                    self.database,
                    PG_HA_0002.code,
                    prev_host.as_deref().unwrap_or("none"),
                    host_port,
                    r.as_str(),
                    new_gen
                );
            }
            log::info!(
                "[db={}] [{}] Switchover completed cleanly (new_primary={}, duration_ms={}, held_transactions_resumed={}, gen={})",
                self.database,
                PG_HA_0006.code,
                host_port,
                dur,
                held,
                new_gen
            );
        } else {
            log::info!(
                "[db={}] HA discovered initial writable primary {} (gen={})",
                self.database,
                host_port,
                new_gen
            );
        }
    }

    fn update_snapshot_state(
        &self,
        next_state: HaState,
        active_primary: Option<String>,
        active_primary_index: Option<usize>,
        generation: u64,
    ) {
        let mut snap = (*self.topology.load_full()).clone();
        snap.ha_state = next_state;
        snap.active_primary = active_primary;
        snap.active_primary_index = active_primary_index;
        snap.upstream_generation = generation;
        self.topology.store(Arc::new(snap));
    }

    fn poll_failover_reason(&self) -> FailoverReason {
        match self.config.mode {
            HaMode::Patroni => FailoverReason::PatroniChange,
            HaMode::HttpProbe => FailoverReason::HttpProbeChange,
            HaMode::SqlProbe | HaMode::Disabled => FailoverReason::SqlProbeChange,
        }
    }
}

fn escape_prom_label(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}
