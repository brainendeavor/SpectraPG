use bytes::Bytes;
use chrono::Utc;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use spectrapg_catalog::CatalogCache;
use spectrapg_protocol::{
    DecodedValue, FieldDescription, PgWireError, decode_bind_params, decode_wire_value,
    extract_optional_trace_tags, reconstruct_sql_with_params,
};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::mpsc;

/// Configuration for the off-hot-path observability & diagnostics engine.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObserveConfig {
    pub ring_buffer_capacity: usize,
    pub n_plus_one_threshold: usize,
    pub burst_window_ms: u64,
    pub slow_query_ms: u64,
    pub idle_in_tx_warn_ms: u64,
    pub bloat_column_warn_bytes: usize,
    #[serde(default)]
    pub gateway_admin_url: String,
}

impl Default for ObserveConfig {
    fn default() -> Self {
        Self {
            ring_buffer_capacity: 4096,
            n_plus_one_threshold: 5,
            burst_window_ms: 50,
            slow_query_ms: 100,
            idle_in_tx_warn_ms: 250,
            bloat_column_warn_bytes: 65_536,
            gateway_admin_url: String::new(),
        }
    }
}

/// Raw wire tap event emitted by `spectrapg-pool` with O(1) `Bytes` slices.
#[derive(Debug, Clone)]
pub struct WireTapEvent {
    pub client_id: u64,
    pub peer_addr: String,
    pub application_name: String,
    pub database: String,
    pub user: String,
    pub tx_id: Option<u64>,
    pub statement_hash: String,
    pub sql: String,
    pub param_oids: Vec<u32>,
    pub param_formats: Vec<i16>,
    pub raw_params: Vec<Option<Bytes>>,
    pub row_fields: Vec<FieldDescription>,
    pub sample_first_row: Vec<Option<Bytes>>,
    pub column_byte_totals: Vec<usize>,
    pub rows_returned: u64,
    pub wire_bytes: usize,
    pub duration_us: u64,
    pub idle_before_query_ms: Option<u64>,
    pub cache_hit: bool,
    pub error: Option<PgWireError>,
    pub timestamp_ms: u64,
    pub session_tags: HashMap<String, String>,
}

/// Decoded and correlated query span stored in the observability ring buffer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordedQuery {
    pub id: u64,
    pub timestamp_ms: u64,
    pub client_id: u64,
    pub peer_addr: String,
    pub application_name: String,
    pub database: String,
    pub user: String,
    pub tx_id: Option<u64>,
    pub statement_hash: String,
    pub sql: String,
    pub params: Vec<DecodedValue>,
    pub reconstructed_sql: Option<String>,
    pub rows_returned: u64,
    pub wire_bytes: usize,
    pub duration_us: u64,
    pub is_slow: bool,
    pub cache_hit: bool,
    pub error: Option<PgWireError>,
    pub correlation: Option<CorrelatedContext>,
}

/// Progressive ecosystem correlation context (attached via causal value matching or optional SQL tags).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CorrelatedContext {
    pub trace_id: String,
    pub operation_name: String,
    pub service: String,
    pub match_method: String,
}

/// External operation context registered by `SpectraGQL` or `SpectraFlux` for Zero-Touch Causal Value Matching.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExternalOperationContext {
    pub trace_id: String,
    pub operation_name: String,
    pub service: String,
    pub started_at_ms: u64,
    pub scalar_values: HashSet<String>,
}

/// Standalone N+1 Query Burst Alert.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NPlusOneAlert {
    pub alert_id: u64,
    pub timestamp_ms: u64,
    pub client_id: u64,
    pub peer_addr: String,
    pub application_name: String,
    pub tx_id: Option<u64>,
    pub statement_hash: String,
    pub sql_template: String,
    pub execution_count: usize,
    pub total_duration_us: u64,
    pub sample_first_params: Vec<String>,
    pub recommendation: String,
    pub correlation: Option<CorrelatedContext>,
}

/// Standalone Idle-in-Transaction Bottleneck Alert.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IdleInTxAlert {
    pub alert_id: u64,
    pub timestamp_ms: u64,
    pub client_id: u64,
    pub peer_addr: String,
    pub application_name: String,
    pub tx_id: u64,
    pub idle_duration_ms: u64,
    pub subsequent_sql: String,
}

/// Standalone DataRow Payload Bloat Alert.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BloatAlert {
    pub alert_id: u64,
    pub timestamp_ms: u64,
    pub statement_hash: String,
    pub sql: String,
    pub column_name: String,
    pub column_bytes: usize,
    pub total_wire_bytes: usize,
    pub rows_returned: u64,
}

/// Reconstructed Error Snapshot when Postgres returns `ErrorResponse ('E')`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryErrorSnapshot {
    pub id: u64,
    pub timestamp_ms: u64,
    pub client_id: u64,
    pub application_name: String,
    pub statement_hash: String,
    pub sql_template: String,
    pub reconstructed_sql: String,
    pub params: Vec<DecodedValue>,
    pub error: PgWireError,
}

/// Shadow `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` candidate generated for slow `SELECT` queries.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShadowExplainCandidate {
    pub id: u64,
    pub timestamp_ms: u64,
    pub statement_hash: String,
    pub duration_us: u64,
    pub explain_sql: String,
}

#[derive(Debug, Clone)]
struct BurstTrackerEntry {
    window_start_ms: u64,
    tx_id: Option<u64>,
    count: usize,
    total_duration_us: u64,
    distinct_first_params: Vec<String>,
    emitted_alert_index: Option<usize>,
}

struct ObserveState {
    queries: VecDeque<RecordedQuery>,
    n_plus_one_alerts: VecDeque<NPlusOneAlert>,
    idle_in_tx_alerts: VecDeque<IdleInTxAlert>,
    bloat_alerts: VecDeque<BloatAlert>,
    error_snapshots: VecDeque<QueryErrorSnapshot>,
    shadow_explain_candidates: VecDeque<ShadowExplainCandidate>,
    burst_trackers: HashMap<(u64, String), BurstTrackerEntry>,
    external_operations: VecDeque<ExternalOperationContext>,
}

/// Summary snapshot returned by `/api/v1/diagnostics` on the `:6433` Admin endpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiagnosticsSummary {
    pub total_queries: u64,
    pub total_errors: u64,
    pub statement_cache_hits: u64,
    pub n_plus_one_alerts: Vec<NPlusOneAlert>,
    pub idle_in_tx_alerts: Vec<IdleInTxAlert>,
    pub bloat_alerts: Vec<BloatAlert>,
    pub recent_errors: Vec<QueryErrorSnapshot>,
    pub shadow_explain_candidates: Vec<ShadowExplainCandidate>,
    pub recent_queries: Vec<RecordedQuery>,
}

/// Filter criteria for `GET /api/v1/queries` off-hot-path ring buffer inspection.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryFilter {
    pub q: Option<String>,
    pub app: Option<String>,
    pub verb: Option<String>,
    pub min_duration_us: Option<u64>,
    pub errors_only: bool,
    pub slow_only: bool,
    pub cache_hit: Option<bool>,
    pub tx_id: Option<u64>,
    pub statement_hash: Option<String>,
    pub client_id: Option<u64>,
    pub exclude_admin: bool,
    pub before_id: Option<u64>,
    pub after_id: Option<u64>,
    pub limit: usize,
}

impl Default for QueryFilter {
    fn default() -> Self {
        Self {
            q: None,
            app: None,
            verb: None,
            min_duration_us: None,
            errors_only: false,
            slow_only: false,
            cache_hit: None,
            tx_id: None,
            statement_hash: None,
            client_id: None,
            exclude_admin: true,
            before_id: None,
            after_id: None,
            limit: 200,
        }
    }
}

/// Paginated, filtered query stream returned by `GET /api/v1/queries`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryStreamPage {
    pub items: Vec<RecordedQuery>,
    pub total_buffered: usize,
    pub matched_count: usize,
    pub latest_id: u64,
    pub distinct_apps: Vec<String>,
    pub slow_query_ms: u64,
}

/// Off-hot-path observability & diagnostics engine.
#[derive(Clone)]
pub struct ObservabilityEngine {
    config: ObserveConfig,
    next_id: Arc<AtomicU64>,
    total_queries: Arc<AtomicU64>,
    total_errors: Arc<AtomicU64>,
    cache_hits: Arc<AtomicU64>,
    state: Arc<RwLock<ObserveState>>,
    catalog: Option<CatalogCache>,
    tap_tx: Option<mpsc::Sender<WireTapEvent>>,
}

impl ObservabilityEngine {
    pub fn new(config: ObserveConfig) -> Self {
        let cap = config.ring_buffer_capacity.max(64);
        Self {
            config,
            next_id: Arc::new(AtomicU64::new(1)),
            total_queries: Arc::new(AtomicU64::new(0)),
            total_errors: Arc::new(AtomicU64::new(0)),
            cache_hits: Arc::new(AtomicU64::new(0)),
            state: Arc::new(RwLock::new(ObserveState {
                queries: VecDeque::with_capacity(cap),
                n_plus_one_alerts: VecDeque::with_capacity(256),
                idle_in_tx_alerts: VecDeque::with_capacity(256),
                bloat_alerts: VecDeque::with_capacity(256),
                error_snapshots: VecDeque::with_capacity(256),
                shadow_explain_candidates: VecDeque::with_capacity(128),
                burst_trackers: HashMap::new(),
                external_operations: VecDeque::with_capacity(512),
            })),
            catalog: None,
            tap_tx: None,
        }
    }

    /// Attaches the live `CatalogCache` so `correlate_query` can use `pg_catalog` foreign-key metadata
    /// when chaining returned `DataRow` values across queries.
    pub fn with_catalog(mut self, catalog: CatalogCache) -> Self {
        self.catalog = Some(catalog);
        self
    }

    /// Spawns an asynchronous background worker that drains a bounded `WireTapEvent` channel
    /// off the proxy hot-path.
    pub fn spawn_background_worker(mut self) -> Self {
        let (tx, mut rx) = mpsc::channel::<WireTapEvent>(self.config.ring_buffer_capacity.max(256));
        self.tap_tx = Some(tx);
        let worker_engine = self.clone();
        tokio::spawn(async move {
            while let Some(ev) = rx.recv().await {
                worker_engine.record_wire_event(ev);
            }
        });
        self
    }

    /// Non-blocking hot-path entry point called by `spectrapg-pool`.
    /// Dispatches to the background tap channel if running, or processes inline if no background worker was spawned.
    pub fn tap_wire_event(&self, ev: WireTapEvent) {
        if let Some(ref tx) = self.tap_tx {
            let _ = tx.try_send(ev);
        } else {
            self.record_wire_event(ev);
        }
    }

    /// Registers an active operation from `SpectraGQL` or `SpectraFlux` for Zero-Touch Causal Value Matching.
    pub fn register_external_operation(
        &self,
        trace_id: impl Into<String>,
        operation_name: impl Into<String>,
        service: impl Into<String>,
        scalar_inputs: impl IntoIterator<Item = String>,
    ) {
        let now_ms = Utc::now().timestamp_millis().max(0) as u64;
        let ctx = ExternalOperationContext {
            trace_id: trace_id.into(),
            operation_name: operation_name.into(),
            service: service.into(),
            started_at_ms: now_ms,
            scalar_values: scalar_inputs.into_iter().filter(|s| !s.is_empty()).collect(),
        };
        let mut st = self.state.write();
        if st.external_operations.len() >= 512 {
            st.external_operations.pop_front();
        }
        st.external_operations.push_back(ctx);
    }

    /// Processes a wire tap event off the hot path: decodes parameters, evaluates N+1 / idle-in-tx / bloat
    /// heuristics, reconstructs error SQL, and performs optional causal value & FK correlation.
    pub fn record_wire_event(&self, ev: WireTapEvent) -> RecordedQuery {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.total_queries.fetch_add(1, Ordering::Relaxed);
        if ev.cache_hit {
            self.cache_hits.fetch_add(1, Ordering::Relaxed);
        }
        if ev.error.is_some() {
            self.total_errors.fetch_add(1, Ordering::Relaxed);
        }

        // 1. Decode $1..$N parameters off-hot-path
        let decoded_params =
            decode_bind_params(&ev.param_formats, &ev.raw_params, &ev.param_oids);

        let is_slow = ev.duration_us >= self.config.slow_query_ms * 1000;
        let reconstructed_sql = if ev.error.is_some() || is_slow {
            Some(reconstruct_sql_with_params(&ev.sql, &decoded_params))
        } else {
            None
        };

        let mut st = self.state.write();

        // 2. Progressive Ecosystem Correlation (Optional SQL Tags OR Causal Value + Foreign Key Matching)
        let correlation = self.correlate_query(&mut st, &ev, &decoded_params);

        // 3. Standalone Error Snapshot Reconstruction
        if let Some(ref wire_err) = ev.error {
            let full_sql = reconstructed_sql
                .clone()
                .unwrap_or_else(|| reconstruct_sql_with_params(&ev.sql, &decoded_params));
            if st.error_snapshots.len() >= 256 {
                st.error_snapshots.pop_front();
            }
            st.error_snapshots.push_back(QueryErrorSnapshot {
                id,
                timestamp_ms: ev.timestamp_ms,
                client_id: ev.client_id,
                application_name: ev.application_name.clone(),
                statement_hash: ev.statement_hash.clone(),
                sql_template: ev.sql.clone(),
                reconstructed_sql: full_sql,
                params: decoded_params.clone(),
                error: wire_err.clone(),
            });
        }

        // 4. Standalone Idle-in-Transaction Bottleneck Detector
        if let (Some(tx_id), Some(idle_ms)) = (ev.tx_id, ev.idle_before_query_ms) {
            if idle_ms >= self.config.idle_in_tx_warn_ms {
                let alert_id = self.next_id.fetch_add(1, Ordering::Relaxed);
                if st.idle_in_tx_alerts.len() >= 256 {
                    st.idle_in_tx_alerts.pop_front();
                }
                st.idle_in_tx_alerts.push_back(IdleInTxAlert {
                    alert_id,
                    timestamp_ms: ev.timestamp_ms,
                    client_id: ev.client_id,
                    peer_addr: ev.peer_addr.clone(),
                    application_name: ev.application_name.clone(),
                    tx_id,
                    idle_duration_ms: idle_ms,
                    subsequent_sql: ev.sql.clone(),
                });
            }
        }

        // 5. Standalone DataRow Payload Bloat Inspector
        for (col_idx, &col_bytes) in ev.column_byte_totals.iter().enumerate() {
            if col_bytes >= self.config.bloat_column_warn_bytes {
                let col_name = ev
                    .row_fields
                    .get(col_idx)
                    .map(|f| f.name.clone())
                    .unwrap_or_else(|| format!("col_{}", col_idx));
                let alert_id = self.next_id.fetch_add(1, Ordering::Relaxed);
                if st.bloat_alerts.len() >= 256 {
                    st.bloat_alerts.pop_front();
                }
                st.bloat_alerts.push_back(BloatAlert {
                    alert_id,
                    timestamp_ms: ev.timestamp_ms,
                    statement_hash: ev.statement_hash.clone(),
                    sql: ev.sql.clone(),
                    column_name: col_name,
                    column_bytes: col_bytes,
                    total_wire_bytes: ev.wire_bytes,
                    rows_returned: ev.rows_returned,
                });
            }
        }

        // 6. Standalone N+1 Query Burst Detector & Shadow EXPLAIN generator for slow SELECTs
        if !ev.statement_hash.is_empty() && ev.sql.trim_start().len() >= 6 {
            let prefix = &ev.sql.trim_start()[..6];
            if prefix.eq_ignore_ascii_case("SELECT") {
                self.update_n_plus_one_detector(&mut st, &ev, &decoded_params, &correlation);
                if is_slow {
                    let full_select = reconstructed_sql
                        .clone()
                        .unwrap_or_else(|| reconstruct_sql_with_params(&ev.sql, &decoded_params));
                    if st.shadow_explain_candidates.len() >= 128 {
                        st.shadow_explain_candidates.pop_front();
                    }
                    st.shadow_explain_candidates.push_back(ShadowExplainCandidate {
                        id,
                        timestamp_ms: ev.timestamp_ms,
                        statement_hash: ev.statement_hash.clone(),
                        duration_us: ev.duration_us,
                        explain_sql: format!(
                            "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {}",
                            full_select
                        ),
                    });
                }
            }
        }

        let recorded = RecordedQuery {
            id,
            timestamp_ms: ev.timestamp_ms,
            client_id: ev.client_id,
            peer_addr: ev.peer_addr,
            application_name: ev.application_name,
            database: ev.database,
            user: ev.user,
            tx_id: ev.tx_id,
            statement_hash: ev.statement_hash,
            sql: ev.sql,
            params: decoded_params,
            reconstructed_sql,
            rows_returned: ev.rows_returned,
            wire_bytes: ev.wire_bytes,
            duration_us: ev.duration_us,
            is_slow,
            cache_hit: ev.cache_hit,
            error: ev.error,
            correlation,
        };

        if st.queries.len() >= self.config.ring_buffer_capacity {
            st.queries.pop_front();
        }
        st.queries.push_back(recorded.clone());
        recorded
    }

    fn correlate_query(
        &self,
        st: &mut ObserveState,
        ev: &WireTapEvent,
        decoded_params: &[DecodedValue],
    ) -> Option<CorrelatedContext> {
        // A. Check optional SQL comment tags (`/* traceparent='...', operation='...' */`)
        let tags = extract_optional_trace_tags(&ev.sql);
        if let Some(tp) = tags.get("traceparent").or_else(|| tags.get("trace_id")) {
            let op = tags
                .get("operation")
                .or_else(|| tags.get("action"))
                .cloned()
                .unwrap_or_else(|| "sql_tagged_op".to_string());
            return Some(CorrelatedContext {
                trace_id: tp.clone(),
                operation_name: op,
                service: ev.application_name.clone(),
                match_method: "sqlcommenter_tag".to_string(),
            });
        }

        // B. Check optional session / `SET LOCAL` tags (`traceparent`, `request.spectra.trace_id`, `request.spectra.operation`)
        if let Some(tp) = ev
            .session_tags
            .get("traceparent")
            .or_else(|| ev.session_tags.get("request.spectra.trace_id"))
        {
            let op = ev
                .session_tags
                .get("request.spectra.operation")
                .or_else(|| ev.session_tags.get("operation"))
                .cloned()
                .unwrap_or_else(|| "set_local_op".to_string());
            return Some(CorrelatedContext {
                trace_id: tp.clone(),
                operation_name: op,
                service: ev.application_name.clone(),
                match_method: "set_local_tag".to_string(),
            });
        }

        // B. Zero-Touch Causal Value & Foreign-Key Fingerprinting against active ExternalOperationContexts
        let param_scalars: Vec<String> = decoded_params
            .iter()
            .filter_map(|p| p.as_scalar_string())
            .collect();

        if param_scalars.is_empty() {
            return None;
        }

        for op_ctx in st.external_operations.iter_mut().rev() {
            let matched = param_scalars
                .iter()
                .any(|val| op_ctx.scalar_values.contains(val));
            if matched {
                // Propagate returned first-row scalar values (e.g., foreign keys like `user_id`, `order_id`,
                // or PK/FK columns resolved via `spectrapg-catalog`) into the operation's causal set
                // so downstream queries in the same request automatically chain!
                let cat_snap = self.catalog.as_ref().map(|c| c.snapshot());
                for (col_idx, cell_opt) in ev.sample_first_row.iter().enumerate() {
                    if let Some(cell_bytes) = cell_opt {
                        let field_meta = ev.row_fields.get(col_idx);
                        let (fmt, oid) = field_meta
                            .map(|f| (f.format_code, f.type_oid))
                            .unwrap_or((0, 0));

                        // If catalog metadata is available for this table OID, verify whether the column is a PK/FK or scalar identifier
                        let is_key_or_id = match (cat_snap.as_deref(), field_meta) {
                            (Some(cat), Some(f)) if f.table_oid != 0 => cat
                                .get_table_by_oid(f.table_oid)
                                .map(|tbl| {
                                    tbl.primary_keys.contains(&f.name)
                                        || tbl.foreign_keys.iter().any(|fk| fk.source_column == f.name)
                                        || f.name == "id"
                                        || f.name.ends_with("_id")
                                })
                                .unwrap_or(true),
                            _ => true,
                        };

                        if is_key_or_id {
                            let decoded_col = decode_wire_value(cell_bytes, fmt, oid);
                            if let Some(s) = decoded_col.as_scalar_string() {
                                if s.len() >= 2 && s.len() <= 128 {
                                    op_ctx.scalar_values.insert(s);
                                }
                            }
                        }
                    }
                }

                return Some(CorrelatedContext {
                    trace_id: op_ctx.trace_id.clone(),
                    operation_name: op_ctx.operation_name.clone(),
                    service: op_ctx.service.clone(),
                    match_method: "causal_value_fingerprint".to_string(),
                });
            }
        }

        None
    }

    fn update_n_plus_one_detector(
        &self,
        st: &mut ObserveState,
        ev: &WireTapEvent,
        decoded_params: &[DecodedValue],
        correlation: &Option<CorrelatedContext>,
    ) {
        let key = (ev.client_id, ev.statement_hash.clone());
        let first_param_str = decoded_params
            .first()
            .map(|p| p.to_sql_literal())
            .unwrap_or_else(|| "()".to_string());

        let reset_window = match st.burst_trackers.get(&key) {
            None => true,
            Some(existing) => {
                if ev.tx_id.is_some() && existing.tx_id == ev.tx_id {
                    false
                } else {
                    ev.timestamp_ms.saturating_sub(existing.window_start_ms)
                        > self.config.burst_window_ms
                }
            }
        };

        if reset_window {
            st.burst_trackers.insert(
                key.clone(),
                BurstTrackerEntry {
                    window_start_ms: ev.timestamp_ms,
                    tx_id: ev.tx_id,
                    count: 1,
                    total_duration_us: ev.duration_us,
                    distinct_first_params: vec![first_param_str],
                    emitted_alert_index: None,
                },
            );
            return;
        }

        let entry = st.burst_trackers.get_mut(&key).unwrap();
        entry.count += 1;
        entry.total_duration_us += ev.duration_us;
        if entry.distinct_first_params.len() < 10
            && !entry.distinct_first_params.contains(&first_param_str)
        {
            entry.distinct_first_params.push(first_param_str);
        }

        if entry.count >= self.config.n_plus_one_threshold {
            let count = entry.count;
            let total_dur = entry.total_duration_us;
            let samples = entry.distinct_first_params.clone();

            if let Some(idx) = entry.emitted_alert_index {
                if let Some(alert) = st.n_plus_one_alerts.get_mut(idx) {
                    alert.execution_count = count;
                    alert.total_duration_us = total_dur;
                    alert.sample_first_params = samples;
                    return;
                }
            }

            let alert_id = self.next_id.fetch_add(1, Ordering::Relaxed);
            let recommendation = build_batch_recommendation(&ev.sql);
            let alert = NPlusOneAlert {
                alert_id,
                timestamp_ms: ev.timestamp_ms,
                client_id: ev.client_id,
                peer_addr: ev.peer_addr.clone(),
                application_name: ev.application_name.clone(),
                tx_id: ev.tx_id,
                statement_hash: ev.statement_hash.clone(),
                sql_template: ev.sql.clone(),
                execution_count: count,
                total_duration_us: total_dur,
                sample_first_params: samples,
                recommendation,
                correlation: correlation.clone(),
            };
            if st.n_plus_one_alerts.len() >= 256 {
                st.n_plus_one_alerts.pop_front();
                // Adjust indices if needed
                for tr in st.burst_trackers.values_mut() {
                    tr.emitted_alert_index = tr.emitted_alert_index.and_then(|i| i.checked_sub(1));
                }
            }
            let new_idx = st.n_plus_one_alerts.len();
            st.n_plus_one_alerts.push_back(alert);
            if let Some(tr) = st.burst_trackers.get_mut(&key) {
                tr.emitted_alert_index = Some(new_idx);
            }
        }
    }

    pub fn diagnostics_summary(&self, max_recent_queries: usize) -> DiagnosticsSummary {
        let st = self.state.read();
        let recent_queries = st
            .queries
            .iter()
            .rev()
            .take(max_recent_queries)
            .cloned()
            .collect();
        DiagnosticsSummary {
            total_queries: self.total_queries.load(Ordering::Relaxed),
            total_errors: self.total_errors.load(Ordering::Relaxed),
            statement_cache_hits: self.cache_hits.load(Ordering::Relaxed),
            n_plus_one_alerts: st.n_plus_one_alerts.iter().cloned().collect(),
            idle_in_tx_alerts: st.idle_in_tx_alerts.iter().cloned().collect(),
            bloat_alerts: st.bloat_alerts.iter().cloned().collect(),
            recent_errors: st.error_snapshots.iter().cloned().collect(),
            shadow_explain_candidates: st.shadow_explain_candidates.iter().cloned().collect(),
            recent_queries,
        }
    }

    /// Searches and filters the full observability ring buffer off the wire hot path.
    /// Populates `reconstructed_sql` on read for returned items so every inspected query
    /// has ready-to-copy runnable SQL without adding work to the hot path.
    pub fn query_stream(&self, filter: &QueryFilter) -> QueryStreamPage {
        let st = self.state.read();
        let total_buffered = st.queries.len();
        let latest_id = st.queries.back().map(|q| q.id).unwrap_or(0);

        let mut app_set = std::collections::BTreeSet::new();
        for q in &st.queries {
            if !q.application_name.is_empty()
                && (!filter.exclude_admin || q.application_name != "spectrapg-admin-runner")
            {
                app_set.insert(q.application_name.clone());
            }
        }
        let distinct_apps: Vec<String> = app_set.into_iter().collect();

        let search_needle = filter
            .q
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_ascii_lowercase());
        let verb_filter = filter
            .verb
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("ALL"))
            .map(|s| s.to_ascii_uppercase());
        let app_filter = filter
            .app
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let hash_filter = filter
            .statement_hash
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let limit = filter.limit.clamp(1, 1000);
        let mut matched_count = 0usize;
        let mut items = Vec::with_capacity(limit.min(total_buffered));

        for q in st.queries.iter().rev() {
            if filter.exclude_admin && q.application_name == "spectrapg-admin-runner" {
                continue;
            }
            if let Some(before) = filter.before_id {
                if q.id >= before {
                    continue;
                }
            }
            if let Some(after) = filter.after_id {
                if q.id <= after {
                    continue;
                }
            }
            if let Some(app) = app_filter {
                if q.application_name != app {
                    continue;
                }
            }
            if let Some(hash) = hash_filter {
                if q.statement_hash != hash {
                    continue;
                }
            }
            if let Some(tx) = filter.tx_id {
                if q.tx_id != Some(tx) {
                    continue;
                }
            }
            if let Some(cid) = filter.client_id {
                if q.client_id != cid {
                    continue;
                }
            }
            if let Some(min_us) = filter.min_duration_us {
                if q.duration_us < min_us {
                    continue;
                }
            }
            if filter.errors_only && q.error.is_none() {
                continue;
            }
            if filter.slow_only && !q.is_slow {
                continue;
            }
            if let Some(hit) = filter.cache_hit {
                if q.cache_hit != hit {
                    continue;
                }
            }
            if let Some(ref verb) = verb_filter {
                let detected = detect_sql_verb(&q.sql);
                if verb == "OTHER" {
                    if matches!(detected, "SELECT" | "INSERT" | "UPDATE" | "DELETE") {
                        continue;
                    }
                } else if detected != verb.as_str() {
                    continue;
                }
            }
            if let Some(ref needle) = search_needle {
                let matches_sql = q.sql.to_ascii_lowercase().contains(needle);
                let matches_recon = q
                    .reconstructed_sql
                    .as_deref()
                    .map(|s| s.to_ascii_lowercase().contains(needle))
                    .unwrap_or(false);
                let matches_hash = q.statement_hash.to_ascii_lowercase().contains(needle);
                let matches_app = q.application_name.to_ascii_lowercase().contains(needle);
                let matches_err = q
                    .error
                    .as_ref()
                    .map(|e| {
                        e.message.to_ascii_lowercase().contains(needle)
                            || e.code.to_ascii_lowercase().contains(needle)
                    })
                    .unwrap_or(false);
                let matches_corr = q
                    .correlation
                    .as_ref()
                    .map(|c| {
                        c.operation_name.to_ascii_lowercase().contains(needle)
                            || c.trace_id.to_ascii_lowercase().contains(needle)
                    })
                    .unwrap_or(false);
                let matches_params = q
                    .params
                    .iter()
                    .any(|p| p.to_sql_literal().to_ascii_lowercase().contains(needle));

                if !(matches_sql
                    || matches_recon
                    || matches_hash
                    || matches_app
                    || matches_err
                    || matches_corr
                    || matches_params)
                {
                    continue;
                }
            }

            matched_count += 1;
            if items.len() < limit {
                let mut cloned = q.clone();
                if cloned.reconstructed_sql.is_none() {
                    cloned.reconstructed_sql = if cloned.params.is_empty() {
                        Some(cloned.sql.clone())
                    } else {
                        Some(reconstruct_sql_with_params(&cloned.sql, &cloned.params))
                    };
                }
                items.push(cloned);
            }
        }

        QueryStreamPage {
            items,
            total_buffered,
            matched_count,
            latest_id,
            distinct_apps,
            slow_query_ms: self.config.slow_query_ms,
        }
    }

    pub fn render_prometheus_metrics(&self, active_backends: usize, idle_backends: usize) -> String {
        let st = self.state.read();
        let total_q = self.total_queries.load(Ordering::Relaxed);
        let total_err = self.total_errors.load(Ordering::Relaxed);
        let cache_hits = self.cache_hits.load(Ordering::Relaxed);
        let n_plus_one = st.n_plus_one_alerts.len();
        let idle_tx = st.idle_in_tx_alerts.len();
        let bloat = st.bloat_alerts.len();

        format!(
            "# HELP spectrapg_queries_total Total SQL queries observed on the PGv3 wire\n\
             # TYPE spectrapg_queries_total counter\n\
             spectrapg_queries_total {}\n\
             # HELP spectrapg_query_errors_total Total PostgreSQL ErrorResponse frames observed\n\
             # TYPE spectrapg_query_errors_total counter\n\
             spectrapg_query_errors_total {}\n\
             # HELP spectrapg_statement_cache_hits_total Global prepared statement cache hits (SPECTRA_P_*)\n\
             # TYPE spectrapg_statement_cache_hits_total counter\n\
             spectrapg_statement_cache_hits_total {}\n\
             # HELP spectrapg_n_plus_one_alerts_total Detected N+1 query bursts\n\
             # TYPE spectrapg_n_plus_one_alerts_total gauge\n\
             spectrapg_n_plus_one_alerts_total {}\n\
             # HELP spectrapg_idle_in_tx_alerts_total Detected idle-in-transaction bottlenecks\n\
             # TYPE spectrapg_idle_in_tx_alerts_total gauge\n\
             spectrapg_idle_in_tx_alerts_total {}\n\
             # HELP spectrapg_bloat_alerts_total Detected column payload bloat alerts\n\
             # TYPE spectrapg_bloat_alerts_total gauge\n\
             spectrapg_bloat_alerts_total {}\n\
             # HELP spectrapg_active_backends Currently checked-out PostgreSQL backend connections\n\
             # TYPE spectrapg_active_backends gauge\n\
             spectrapg_active_backends {}\n\
             # HELP spectrapg_idle_backends Currently idle PostgreSQL backend connections\n\
             # TYPE spectrapg_idle_backends gauge\n\
             spectrapg_idle_backends {}\n",
            total_q, total_err, cache_hits, n_plus_one, idle_tx, bloat, active_backends, idle_backends
        )
    }

    /// Returns numeric counter/gauge totals for Prometheus export without exposing SQL or parameters.
    pub fn prometheus_counters(&self) -> (u64, u64, u64, usize, usize, usize) {
        let st = self.state.read();
        (
            self.total_queries.load(Ordering::Relaxed),
            self.total_errors.load(Ordering::Relaxed),
            self.cache_hits.load(Ordering::Relaxed),
            st.n_plus_one_alerts.len(),
            st.idle_in_tx_alerts.len(),
            st.bloat_alerts.len(),
        )
    }
}

/// Per-database pool connection counts passed into `ObserveRegistry::render_prometheus_metrics_multi`.
#[derive(Debug, Clone)]
pub struct PoolPrometheusStat {
    pub database: String,
    pub active_backends: usize,
    pub idle_backends: usize,
    pub active_clients: usize,
    pub waiting_clients: usize,
}

/// Strictly isolated per-database registry of `ObservabilityEngine` instances.
///
/// Every configured database owns its own `ObservabilityEngine` with completely separate query
/// ring buffers, error snapshots, N+1 burst trackers, and `external_operations` causal value sets.
/// There is no default or fallback lookup; callers must specify an exact database name.
#[derive(Clone, Default)]
pub struct ObserveRegistry {
    engines: Arc<RwLock<BTreeMap<String, ObservabilityEngine>>>,
}

impl ObserveRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&self, db: impl Into<String>, engine: ObservabilityEngine) {
        self.engines.write().insert(db.into(), engine);
    }

    pub fn get(&self, db: &str) -> Option<ObservabilityEngine> {
        self.engines.read().get(db).cloned()
    }

    pub fn database_names(&self) -> Vec<String> {
        self.engines.read().keys().cloned().collect()
    }

    /// Renders both aggregate counters/gauges and per-database labeled Prometheus metrics.
    pub fn render_prometheus_metrics_multi(&self, pool_stats: &[PoolPrometheusStat]) -> String {
        let engines_guard = self.engines.read();
        let mut total_q = 0u64;
        let mut total_err = 0u64;
        let mut total_hits = 0u64;
        let mut total_n1 = 0usize;
        let mut total_idle_tx = 0usize;
        let mut total_bloat = 0usize;

        let mut per_db_obs = Vec::with_capacity(engines_guard.len());
        for (db, eng) in engines_guard.iter() {
            let (q, err, hits, n1, idle_tx, bloat) = eng.prometheus_counters();
            total_q += q;
            total_err += err;
            total_hits += hits;
            total_n1 += n1;
            total_idle_tx += idle_tx;
            total_bloat += bloat;
            per_db_obs.push((db.clone(), q, err, hits, n1, idle_tx, bloat));
        }
        drop(engines_guard);

        let total_active_backends: usize = pool_stats.iter().map(|p| p.active_backends).sum();
        let total_idle_backends: usize = pool_stats.iter().map(|p| p.idle_backends).sum();

        let mut out = format!(
            "# HELP spectrapg_queries_total Total SQL queries observed on the PGv3 wire\n\
             # TYPE spectrapg_queries_total counter\n\
             spectrapg_queries_total {}\n\
             # HELP spectrapg_query_errors_total Total PostgreSQL ErrorResponse frames observed\n\
             # TYPE spectrapg_query_errors_total counter\n\
             spectrapg_query_errors_total {}\n\
             # HELP spectrapg_statement_cache_hits_total Global prepared statement cache hits (SPECTRA_P_*)\n\
             # TYPE spectrapg_statement_cache_hits_total counter\n\
             spectrapg_statement_cache_hits_total {}\n\
             # HELP spectrapg_n_plus_one_alerts_total Detected N+1 query bursts\n\
             # TYPE spectrapg_n_plus_one_alerts_total gauge\n\
             spectrapg_n_plus_one_alerts_total {}\n\
             # HELP spectrapg_idle_in_tx_alerts_total Detected idle-in-transaction bottlenecks\n\
             # TYPE spectrapg_idle_in_tx_alerts_total gauge\n\
             spectrapg_idle_in_tx_alerts_total {}\n\
             # HELP spectrapg_bloat_alerts_total Detected column payload bloat alerts\n\
             # TYPE spectrapg_bloat_alerts_total gauge\n\
             spectrapg_bloat_alerts_total {}\n\
             # HELP spectrapg_active_backends Currently checked-out PostgreSQL backend connections\n\
             # TYPE spectrapg_active_backends gauge\n\
             spectrapg_active_backends {}\n\
             # HELP spectrapg_idle_backends Currently idle PostgreSQL backend connections\n\
             # TYPE spectrapg_idle_backends gauge\n\
             spectrapg_idle_backends {}\n",
            total_q,
            total_err,
            total_hits,
            total_n1,
            total_idle_tx,
            total_bloat,
            total_active_backends,
            total_idle_backends
        );

        if !per_db_obs.is_empty() {
            out.push_str("# HELP spectrapg_pool_queries_total Per-database SQL queries observed\n");
            out.push_str("# TYPE spectrapg_pool_queries_total counter\n");
            for (db, q, _, _, _, _, _) in &per_db_obs {
                out.push_str(&format!(
                    "spectrapg_pool_queries_total{{database=\"{}\"}} {}\n",
                    escape_prom_label(db),
                    q
                ));
            }
            out.push_str("# HELP spectrapg_pool_query_errors_total Per-database PostgreSQL ErrorResponse frames\n");
            out.push_str("# TYPE spectrapg_pool_query_errors_total counter\n");
            for (db, _, err, _, _, _, _) in &per_db_obs {
                out.push_str(&format!(
                    "spectrapg_pool_query_errors_total{{database=\"{}\"}} {}\n",
                    escape_prom_label(db),
                    err
                ));
            }
            out.push_str("# HELP spectrapg_pool_statement_cache_hits_total Per-database prepared statement cache hits\n");
            out.push_str("# TYPE spectrapg_pool_statement_cache_hits_total counter\n");
            for (db, _, _, hits, _, _, _) in &per_db_obs {
                out.push_str(&format!(
                    "spectrapg_pool_statement_cache_hits_total{{database=\"{}\"}} {}\n",
                    escape_prom_label(db),
                    hits
                ));
            }
        }

        if !pool_stats.is_empty() {
            out.push_str("# HELP spectrapg_pool_active_backends Per-database active PostgreSQL backend connections\n");
            out.push_str("# TYPE spectrapg_pool_active_backends gauge\n");
            for p in pool_stats {
                out.push_str(&format!(
                    "spectrapg_pool_active_backends{{database=\"{}\"}} {}\n",
                    escape_prom_label(&p.database),
                    p.active_backends
                ));
            }
            out.push_str("# HELP spectrapg_pool_idle_backends Per-database idle PostgreSQL backend connections\n");
            out.push_str("# TYPE spectrapg_pool_idle_backends gauge\n");
            for p in pool_stats {
                out.push_str(&format!(
                    "spectrapg_pool_idle_backends{{database=\"{}\"}} {}\n",
                    escape_prom_label(&p.database),
                    p.idle_backends
                ));
            }
            out.push_str("# HELP spectrapg_pool_active_clients Per-database connected PGv3 clients\n");
            out.push_str("# TYPE spectrapg_pool_active_clients gauge\n");
            for p in pool_stats {
                out.push_str(&format!(
                    "spectrapg_pool_active_clients{{database=\"{}\"}} {}\n",
                    escape_prom_label(&p.database),
                    p.active_clients
                ));
            }
            out.push_str("# HELP spectrapg_pool_waiting_clients Per-database clients waiting for a backend\n");
            out.push_str("# TYPE spectrapg_pool_waiting_clients gauge\n");
            for p in pool_stats {
                out.push_str(&format!(
                    "spectrapg_pool_waiting_clients{{database=\"{}\"}} {}\n",
                    escape_prom_label(&p.database),
                    p.waiting_clients
                ));
            }
        }

        out
    }
}

fn detect_sql_verb(sql: &str) -> &'static str {
    let mut s = sql.trim_start();
    loop {
        if let Some(rest) = s.strip_prefix("/*") {
            if let Some(end) = rest.find("*/") {
                s = rest[end + 2..].trim_start();
                continue;
            }
            break;
        }
        if let Some(rest) = s.strip_prefix("--") {
            if let Some(nl) = rest.find('\n') {
                s = rest[nl + 1..].trim_start();
                continue;
            }
            return "OTHER";
        }
        break;
    }
    let word = s
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()
        .unwrap_or("");
    if word.eq_ignore_ascii_case("SELECT") || word.eq_ignore_ascii_case("WITH") {
        "SELECT"
    } else if word.eq_ignore_ascii_case("INSERT") {
        "INSERT"
    } else if word.eq_ignore_ascii_case("UPDATE") {
        "UPDATE"
    } else if word.eq_ignore_ascii_case("DELETE") {
        "DELETE"
    } else {
        "OTHER"
    }
}

fn escape_prom_label(val: &str) -> String {
    val.replace('\\', "\\\\").replace('"', "\\\"")
}

fn build_batch_recommendation(sql: &str) -> String {
    if sql.contains("= $1") {
        format!(
            "Replace repeated scalar lookups with a single batched array query: `{}`",
            sql.replacen("= $1", "= ANY($1)", 1)
        )
    } else {
        "Batch repeated single-row lookups using `WHERE col = ANY($1)` or a single JOIN.".to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use spectrapg_protocol::{OID_INT8, OID_TEXT};

    fn base_event(client_id: u64, tx_id: Option<u64>, hash: &str, sql: &str) -> WireTapEvent {
        WireTapEvent {
            client_id,
            peer_addr: "127.0.0.1:51234".to_string(),
            application_name: "order-service".to_string(),
            database: "shop".to_string(),
            user: "postgres".to_string(),
            tx_id,
            statement_hash: hash.to_string(),
            sql: sql.to_string(),
            param_oids: vec![OID_INT8],
            param_formats: vec![0],
            raw_params: vec![Some(Bytes::from("101"))],
            row_fields: vec![],
            sample_first_row: vec![],
            column_byte_totals: vec![],
            rows_returned: 1,
            wire_bytes: 64,
            duration_us: 450,
            idle_before_query_ms: None,
            cache_hit: true,
            error: None,
            timestamp_ms: 1_700_000_000_000,
            session_tags: HashMap::new(),
        }
    }

    #[test]
    fn test_standalone_n_plus_one_detection() {
        let engine = ObservabilityEngine::new(ObserveConfig {
            n_plus_one_threshold: 4,
            ..Default::default()
        });

        for i in 1..=6 {
            let mut ev = base_event(
                10,
                Some(99),
                "SPECTRA_P_1122334455667788",
                "SELECT * FROM line_items WHERE order_id = $1",
            );
            ev.raw_params = vec![Some(Bytes::from(i.to_string()))];
            engine.record_wire_event(ev);
        }

        let summary = engine.diagnostics_summary(10);
        assert_eq!(summary.n_plus_one_alerts.len(), 1);
        let alert = &summary.n_plus_one_alerts[0];
        assert_eq!(alert.execution_count, 6);
        assert_eq!(alert.application_name, "order-service");
        assert!(alert.recommendation.contains("= ANY($1)"));
    }

    #[test]
    fn test_causal_value_and_foreign_key_chaining_correlation() {
        let engine = ObservabilityEngine::new(ObserveConfig::default());

        // 1. SpectraGQL registers an operation `GetOrderDetails` with input scalar `ord_991`
        engine.register_external_operation(
            "trace-abc-123",
            "GetOrderDetails",
            "SpectraGQL",
            vec!["ord_991".to_string()],
        );

        // 2. First SQL query looks up order `ord_991` and returns `customer_id = "cust_777"` in DataRow
        let mut q1 = base_event(
            1,
            Some(1),
            "SPECTRA_P_order",
            "SELECT id, customer_id FROM orders WHERE id = $1",
        );
        q1.param_oids = vec![OID_TEXT];
        q1.raw_params = vec![Some(Bytes::from_static(b"ord_991"))];
        q1.row_fields = vec![
            FieldDescription {
                name: "id".to_string(),
                table_oid: 1,
                column_attr_num: 1,
                type_oid: OID_TEXT,
                type_size: -1,
                type_modifier: -1,
                format_code: 0,
            },
            FieldDescription {
                name: "customer_id".to_string(),
                table_oid: 1,
                column_attr_num: 2,
                type_oid: OID_TEXT,
                type_size: -1,
                type_modifier: -1,
                format_code: 0,
            },
        ];
        q1.sample_first_row = vec![
            Some(Bytes::from_static(b"ord_991")),
            Some(Bytes::from_static(b"cust_777")),
        ];

        let rec1 = engine.record_wire_event(q1);
        let corr1 = rec1.correlation.expect("Query 1 correlated via ord_991");
        assert_eq!(corr1.trace_id, "trace-abc-123");
        assert_eq!(corr1.operation_name, "GetOrderDetails");

        // 3. Second SQL query looks up customer `cust_777` (chained via foreign key from Query 1's DataRow!)
        let mut q2 = base_event(
            1,
            Some(1),
            "SPECTRA_P_cust",
            "SELECT id, email FROM customers WHERE id = $1",
        );
        q2.param_oids = vec![OID_TEXT];
        q2.raw_params = vec![Some(Bytes::from_static(b"cust_777"))];

        let rec2 = engine.record_wire_event(q2);
        let corr2 = rec2
            .correlation
            .expect("Query 2 correlated via FK value cust_777");
        assert_eq!(corr2.trace_id, "trace-abc-123");
        assert_eq!(corr2.operation_name, "GetOrderDetails");
    }

    #[test]
    fn test_error_response_sql_reconstruction() {
        let engine = ObservabilityEngine::new(ObserveConfig::default());
        let mut ev = base_event(
            2,
            None,
            "SPECTRA_P_ins",
            "INSERT INTO users (id, email) VALUES ($1, $2)",
        );
        ev.param_oids = vec![OID_INT8, OID_TEXT];
        ev.raw_params = vec![
            Some(Bytes::from_static(b"42")),
            Some(Bytes::from_static(b"alice@example.com")),
        ];
        ev.error = Some(PgWireError {
            severity: "ERROR".to_string(),
            code: "23505".to_string(),
            message: "duplicate key value violates unique constraint \"users_email_key\""
                .to_string(),
            detail: None,
            hint: None,
        });

        engine.record_wire_event(ev);
        let summary = engine.diagnostics_summary(10);
        assert_eq!(summary.recent_errors.len(), 1);
        assert_eq!(
            summary.recent_errors[0].reconstructed_sql,
            "INSERT INTO users (id, email) VALUES (42, 'alice@example.com')"
        );
    }

    #[test]
    fn test_idle_in_tx_bloat_shadow_explain_and_set_local_correlation() {
        let engine = ObservabilityEngine::new(ObserveConfig {
            slow_query_ms: 50,
            idle_in_tx_warn_ms: 200,
            bloat_column_warn_bytes: 1024,
            ..Default::default()
        });

        let mut ev = base_event(
            3,
            Some(77),
            "SPECTRA_P_slow_bloat",
            "SELECT id, payload_blob FROM audit_logs WHERE id = $1",
        );
        ev.duration_us = 85_000; // 85ms (> 50ms slow_query_ms)
        ev.idle_before_query_ms = Some(340); // 340ms (> 200ms idle_in_tx_warn_ms)
        ev.row_fields = vec![
            FieldDescription {
                name: "id".to_string(),
                table_oid: 10,
                column_attr_num: 1,
                type_oid: OID_INT8,
                type_size: 8,
                type_modifier: -1,
                format_code: 0,
            },
            FieldDescription {
                name: "payload_blob".to_string(),
                table_oid: 10,
                column_attr_num: 2,
                type_oid: OID_TEXT,
                type_size: -1,
                type_modifier: -1,
                format_code: 0,
            },
        ];
        ev.column_byte_totals = vec![8, 4096]; // 4096 bytes (> 1024 bloat threshold)
        ev.session_tags
            .insert("request.spectra.trace_id".to_string(), "trace-set-local-99".to_string());
        ev.session_tags
            .insert("request.spectra.operation".to_string(), "AuditExport".to_string());

        let rec = engine.record_wire_event(ev);
        let corr = rec.correlation.expect("SET LOCAL correlation");
        assert_eq!(corr.trace_id, "trace-set-local-99");
        assert_eq!(corr.operation_name, "AuditExport");
        assert_eq!(corr.match_method, "set_local_tag");

        let diag = engine.diagnostics_summary(10);
        assert_eq!(diag.idle_in_tx_alerts.len(), 1);
        assert_eq!(diag.idle_in_tx_alerts[0].idle_duration_ms, 340);
        assert_eq!(diag.bloat_alerts.len(), 1);
        assert_eq!(diag.bloat_alerts[0].column_name, "payload_blob");
        assert_eq!(diag.shadow_explain_candidates.len(), 1);
        assert!(
            diag.shadow_explain_candidates[0]
                .explain_sql
                .starts_with("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT id, payload_blob")
        );
    }

    #[test]
    fn test_query_stream_search_filters_and_reconstructs_sql() {
        let engine = ObservabilityEngine::new(ObserveConfig {
            slow_query_ms: 50,
            ..Default::default()
        });

        let mut q1 = base_event(1, Some(10), "H1", "SELECT * FROM users WHERE email = $1");
        q1.application_name = "web-api".to_string();
        q1.param_oids = vec![OID_TEXT];
        q1.raw_params = vec![Some(Bytes::from_static(b"alice@example.com"))];
        q1.duration_us = 1_200;
        engine.record_wire_event(q1);

        let mut q2 = base_event(2, Some(20), "H2", "INSERT INTO orders (id) VALUES ($1)");
        q2.application_name = "worker".to_string();
        q2.duration_us = 80_000; // slow
        q2.cache_hit = false;
        q2.error = Some(PgWireError {
            severity: "ERROR".to_string(),
            code: "23505".to_string(),
            message: "duplicate order".to_string(),
            detail: None,
            hint: None,
        });
        engine.record_wire_event(q2);

        let mut q_admin = base_event(0, None, "H3", "SELECT 1");
        q_admin.application_name = "spectrapg-admin-runner".to_string();
        engine.record_wire_event(q_admin);

        // Default excludes admin runner and reconstructs SQL for fast queries on read
        let all = engine.query_stream(&QueryFilter::default());
        assert_eq!(all.matched_count, 2);
        assert_eq!(all.distinct_apps, vec!["web-api", "worker"]);
        let user_q = all.items.iter().find(|q| q.statement_hash == "H1").unwrap();
        assert_eq!(
            user_q.reconstructed_sql.as_deref(),
            Some("SELECT * FROM users WHERE email = 'alice@example.com'")
        );

        // Search by param value
        let by_param = engine.query_stream(&QueryFilter {
            q: Some("alice@example.com".to_string()),
            ..Default::default()
        });
        assert_eq!(by_param.matched_count, 1);
        assert_eq!(by_param.items[0].statement_hash, "H1");

        // Filter by verb + errors_only + slow_only
        let errs = engine.query_stream(&QueryFilter {
            verb: Some("INSERT".to_string()),
            errors_only: true,
            slow_only: true,
            cache_hit: Some(false),
            ..Default::default()
        });
        assert_eq!(errs.matched_count, 1);
        assert_eq!(errs.items[0].statement_hash, "H2");

        // Filter by tx_id
        let by_tx = engine.query_stream(&QueryFilter {
            tx_id: Some(10),
            ..Default::default()
        });
        assert_eq!(by_tx.matched_count, 1);
        assert_eq!(by_tx.items[0].statement_hash, "H1");
    }
}
