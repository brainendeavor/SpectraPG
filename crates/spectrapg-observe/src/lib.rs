pub mod security;
pub mod sink;

use bytes::Bytes;
use chrono::Utc;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
pub use sink::{
    LogSinkConfig, LogSinkFilter, LogSinkMode, QueryLogSink, resolve_log_file_path,
};
use spectrapg_catalog::CatalogCache;
use spectrapg_protocol::{
    DecodedValue, FieldDescription, PgWireError, canonicalize_trace_id, decode_bind_params,
    decode_wire_value, extract_optional_trace_tags, reconstruct_sql_with_params,
    strip_leading_sql_comments,
};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;

const MAX_EXTERNAL_OP_SCALARS: usize = 256;
const RETROACTIVE_BACKFILL_WINDOW_MS: u64 = 2_000;
const MIN_SCALAR_STR_LEN: usize = 4;
const MAX_SCALAR_STR_LEN: usize = 128;
const MIN_SCALAR_INT_ABS: i64 = 1000;

const LOW_CARDINALITY_SCALARS: &[&str] = &[
    "true", "false", "null", "none", "asc", "desc", "active", "inactive", "pending", "default",
    "unknown", "admin", "user", "public", "private", "open", "closed", "draft", "deleted", "all",
    "any", "new", "old", "yes", "no", "ok", "error", "failed", "success", "completed",
];

/// Returns true when a scalar string has enough cardinality to safely participate in
/// Zero-Touch Causal Value Fingerprinting without mis-attributing concurrent queries.
pub fn is_high_entropy_scalar(val: &str) -> bool {
    let trimmed = val.trim();
    let len = trimmed.len();
    if len < MIN_SCALAR_STR_LEN || len > MAX_SCALAR_STR_LEN {
        return false;
    }
    if trimmed.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return false;
    }
    if let Ok(n) = trimmed.parse::<i64>() {
        return n.saturating_abs() >= MIN_SCALAR_INT_ABS;
    }
    let lower = trimmed.to_ascii_lowercase();
    !LOW_CARDINALITY_SCALARS.contains(&lower.as_str())
}

/// Controls which queries are retained in the in-memory observability ring buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryCaptureMode {
    /// Capture all non-ignored queries (default for local DX; bounded by `max_buffer_bytes`).
    #[default]
    All,
    /// Only retain slow queries (`duration >= slow_query_ms`) and errors (recommended for production).
    SlowAndErrors,
    /// Retain 100% of slow queries and errors, plus `sample_rate` fraction of normal queries.
    Sampled,
    /// Disable query stream capture (counters remain active).
    Off,
}

impl QueryCaptureMode {
    pub fn from_str_lossy(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "all" => Some(Self::All),
            "slow_and_errors" | "slow" | "errors" => Some(Self::SlowAndErrors),
            "sampled" | "sample" => Some(Self::Sampled),
            "off" | "none" | "disabled" => Some(Self::Off),
            _ => None,
        }
    }

    pub fn to_u8(self) -> u8 {
        match self {
            Self::All => 0,
            Self::SlowAndErrors => 1,
            Self::Sampled => 2,
            Self::Off => 3,
        }
    }

    pub fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::All,
            1 => Self::SlowAndErrors,
            2 => Self::Sampled,
            3 => Self::Off,
            _ => Self::All,
        }
    }
}

fn current_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Controls how bind parameters and SQL string literals are stored and exposed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParamCaptureMode {
    /// Do not store bind parameters and mask all inline SQL string literals.
    None = 0,
    /// Strict compliance: replace all bind parameters with `[REDACTED:<type>]` and mask all SQL string literals.
    Redacted = 1,
    /// Default (DX + safety): keep non-sensitive scalars (`int`, `bool`, `uuid`, `timestamp`, short literals)
    /// visible while automatically masking sensitive columns, emails, JWTs/keys, JSONB, bytea, and long strings.
    #[default]
    Safe = 2,
    /// Full parameter capture (truncated to `max_param_bytes`) and runnable `reconstructed_sql`.
    Raw = 3,
}

impl ParamCaptureMode {
    pub fn from_str_lossy(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "none" | "off" => Some(Self::None),
            "redacted" | "redact" | "masked" => Some(Self::Redacted),
            "safe" | "smart" => Some(Self::Safe),
            "raw" | "full" => Some(Self::Raw),
            _ => None,
        }
    }

    pub fn to_u8(self) -> u8 {
        match self {
            Self::None => 0,
            Self::Redacted => 1,
            Self::Safe => 2,
            Self::Raw => 3,
        }
    }

    pub fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::None,
            1 => Self::Redacted,
            2 => Self::Safe,
            3 => Self::Raw,
            _ => Self::Safe,
        }
    }
}

fn default_max_param_capture_mode() -> ParamCaptureMode {
    ParamCaptureMode::Raw
}

fn default_ring_buffer_capacity() -> usize {
    4096
}
fn default_max_buffer_bytes() -> usize {
    16 * 1024 * 1024 // 16 MiB per database
}
fn default_max_sql_bytes() -> usize {
    8192
}
fn default_max_param_bytes() -> usize {
    256
}
fn default_max_params_per_query() -> usize {
    64
}
fn default_retention_secs() -> u64 {
    3600
}
fn default_max_burst_trackers() -> usize {
    4096
}
fn default_sample_rate() -> f64 {
    0.05
}
fn default_n_plus_one_threshold() -> usize {
    5
}
fn default_burst_window_ms() -> u64 {
    50
}
fn default_slow_query_ms() -> u64 {
    100
}
fn default_idle_in_tx_warn_ms() -> u64 {
    250
}
fn default_bloat_column_warn_bytes() -> usize {
    65_536
}
fn default_correlation_ttl_ms() -> u64 {
    30_000
}
fn default_ignore_sql_prefixes() -> Vec<String> {
    vec![
        "SELECT 1".to_string(),
        "DISCARD ALL".to_string(),
        "DEALLOCATE".to_string(),
    ]
}

/// Configuration for the off-hot-path observability & diagnostics engine.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObserveConfig {
    #[serde(default = "default_ring_buffer_capacity")]
    pub ring_buffer_capacity: usize,
    #[serde(default = "default_max_buffer_bytes")]
    pub max_buffer_bytes: usize,
    #[serde(default = "default_max_sql_bytes")]
    pub max_sql_bytes: usize,
    #[serde(default = "default_max_param_bytes")]
    pub max_param_bytes: usize,
    #[serde(default = "default_max_params_per_query")]
    pub max_params_per_query: usize,
    #[serde(default = "default_retention_secs")]
    pub retention_secs: u64,
    #[serde(default = "default_max_burst_trackers")]
    pub max_burst_trackers: usize,
    #[serde(default)]
    pub capture_mode: QueryCaptureMode,
    #[serde(default = "default_sample_rate")]
    pub sample_rate: f64,
    #[serde(default)]
    pub param_capture_mode: ParamCaptureMode,
    #[serde(default = "default_max_param_capture_mode")]
    pub max_param_capture_mode: ParamCaptureMode,
    #[serde(default = "default_ignore_sql_prefixes")]
    pub ignore_sql_prefixes: Vec<String>,
    #[serde(default = "default_n_plus_one_threshold")]
    pub n_plus_one_threshold: usize,
    #[serde(default = "default_burst_window_ms")]
    pub burst_window_ms: u64,
    #[serde(default = "default_slow_query_ms")]
    pub slow_query_ms: u64,
    #[serde(default = "default_idle_in_tx_warn_ms")]
    pub idle_in_tx_warn_ms: u64,
    #[serde(default = "default_bloat_column_warn_bytes")]
    pub bloat_column_warn_bytes: usize,
    #[serde(default = "default_correlation_ttl_ms")]
    pub correlation_ttl_ms: u64,
    #[serde(default)]
    pub gateway_admin_url: String,
    #[serde(default)]
    pub log_sink: LogSinkConfig,
}

impl Default for ObserveConfig {
    fn default() -> Self {
        Self {
            ring_buffer_capacity: default_ring_buffer_capacity(),
            max_buffer_bytes: default_max_buffer_bytes(),
            max_sql_bytes: default_max_sql_bytes(),
            max_param_bytes: default_max_param_bytes(),
            max_params_per_query: default_max_params_per_query(),
            retention_secs: default_retention_secs(),
            max_burst_trackers: default_max_burst_trackers(),
            capture_mode: QueryCaptureMode::All,
            sample_rate: default_sample_rate(),
            param_capture_mode: ParamCaptureMode::Safe,
            max_param_capture_mode: ParamCaptureMode::Raw,
            ignore_sql_prefixes: default_ignore_sql_prefixes(),
            n_plus_one_threshold: default_n_plus_one_threshold(),
            burst_window_ms: default_burst_window_ms(),
            slow_query_ms: default_slow_query_ms(),
            idle_in_tx_warn_ms: default_idle_in_tx_warn_ms(),
            bloat_column_warn_bytes: default_bloat_column_warn_bytes(),
            correlation_ttl_ms: default_correlation_ttl_ms(),
            gateway_admin_url: String::new(),
            log_sink: LogSinkConfig::default(),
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
    #[serde(default)]
    pub params_redacted: bool,
}

impl RecordedQuery {
    /// Estimates the heap + struct memory footprint of this entry for ring-buffer byte budgeting.
    pub fn estimated_bytes(&self) -> usize {
        let mut bytes = std::mem::size_of::<Self>()
            + self.peer_addr.len()
            + self.application_name.len()
            + self.database.len()
            + self.user.len()
            + self.statement_hash.len()
            + self.sql.len()
            + self.reconstructed_sql.as_ref().map(|s| s.len()).unwrap_or(0);
        for p in &self.params {
            bytes += std::mem::size_of::<DecodedValue>()
                + match p {
                    DecodedValue::Text(s)
                    | DecodedValue::Uuid(s)
                    | DecodedValue::Timestamp(s)
                    | DecodedValue::BytesHex(s) => s.len(),
                    DecodedValue::Json(v) => v.to_string().len(),
                    _ => 0,
                };
        }
        if let Some(ref err) = self.error {
            bytes += err.severity.len()
                + err.code.len()
                + err.message.len()
                + err.detail.as_ref().map(|s| s.len()).unwrap_or(0)
                + err.hint.as_ref().map(|s| s.len()).unwrap_or(0);
        }
        if let Some(ref c) = self.correlation {
            bytes += c.trace_id.len()
                + c.operation_name.len()
                + c.service.len()
                + c.match_method.len();
        }
        bytes
    }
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

/// Breakdown of correlated buffered queries by match mechanism.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct CorrelationMethodCounts {
    pub causal_value_fingerprint: usize,
    pub sqlcommenter_tag: usize,
    pub set_local_tag: usize,
    pub other: usize,
}

/// Per-trace SQL execution rollup surfaced by `GET /api/v1/correlate`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CorrelatedTraceSummary {
    pub trace_id: String,
    pub operation_name: String,
    pub service: String,
    pub match_methods: Vec<String>,
    pub query_count: usize,
    pub error_count: usize,
    pub slow_count: usize,
    pub total_duration_us: u64,
    pub first_seen_ms: u64,
    pub last_seen_ms: u64,
    pub scalar_count: usize,
    pub active: bool,
}

/// Privacy-safe summary of a registered external operation in the 512-entry causal fingerprint window.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActiveExternalOperationSummary {
    pub trace_id: String,
    pub operation_name: String,
    pub service: String,
    pub started_at_ms: u64,
    pub scalar_count: usize,
    pub scalar_preview: Vec<String>,
    pub matched_queries: usize,
}

/// Rich causal correlation snapshot returned by `GET /api/v1/correlate`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CorrelationOverview {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    pub total_buffered_queries: usize,
    pub correlated_queries: usize,
    pub correlation_rate_pct: f64,
    pub active_operations_count: usize,
    pub max_active_operations: usize,
    pub by_method: CorrelationMethodCounts,
    pub traces: Vec<CorrelatedTraceSummary>,
    pub active_operations: Vec<ActiveExternalOperationSummary>,
}

/// Standalone N+1 Query Burst Alert.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NPlusOneAlert {
    #[serde(default = "default_n_plus_one_code")]
    pub alert_code: String,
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
    #[serde(default = "default_idle_in_tx_code")]
    pub alert_code: String,
    pub alert_id: u64,
    pub timestamp_ms: u64,
    pub client_id: u64,
    pub peer_addr: String,
    pub application_name: String,
    pub tx_id: u64,
    pub idle_duration_ms: u64,
    pub subsequent_sql: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub correlation: Option<CorrelatedContext>,
}

/// Standalone DataRow Payload Bloat Alert.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BloatAlert {
    #[serde(default = "default_bloat_code")]
    pub alert_code: String,
    pub alert_id: u64,
    pub timestamp_ms: u64,
    pub statement_hash: String,
    pub sql: String,
    pub column_name: String,
    pub column_bytes: usize,
    pub total_wire_bytes: usize,
    pub rows_returned: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub correlation: Option<CorrelatedContext>,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub correlation: Option<CorrelatedContext>,
}

/// Shadow `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` candidate generated for slow `SELECT` queries.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShadowExplainCandidate {
    #[serde(default = "default_slow_query_code")]
    pub alert_code: String,
    pub id: u64,
    pub timestamp_ms: u64,
    pub statement_hash: String,
    pub duration_us: u64,
    pub explain_sql: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub correlation: Option<CorrelatedContext>,
}

fn default_n_plus_one_code() -> String {
    spectrapg_diagnostics::PG_ALT_0001.code.to_string()
}

fn default_idle_in_tx_code() -> String {
    spectrapg_diagnostics::PG_ALT_0002.code.to_string()
}

fn default_bloat_code() -> String {
    spectrapg_diagnostics::PG_ALT_0003.code.to_string()
}

fn default_slow_query_code() -> String {
    spectrapg_diagnostics::PG_ALT_0004.code.to_string()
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
    queries_bytes: usize,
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
    pub buffer_bytes: usize,
    pub max_buffer_bytes: usize,
    pub dropped_events: u64,
    pub capture_mode: QueryCaptureMode,
    pub default_capture_mode: QueryCaptureMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capture_mode_revert_at_ms: Option<u64>,
    pub param_capture_mode: ParamCaptureMode,
    pub default_param_capture_mode: ParamCaptureMode,
    pub max_param_capture_mode: ParamCaptureMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub param_capture_mode_revert_at_ms: Option<u64>,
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
    pub user: Option<String>,
    pub verb: Option<String>,
    pub min_duration_us: Option<u64>,
    pub errors_only: bool,
    pub slow_only: bool,
    pub cache_hit: Option<bool>,
    pub tx_id: Option<u64>,
    pub statement_hash: Option<String>,
    pub trace_id: Option<String>,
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
            user: None,
            verb: None,
            min_duration_us: None,
            errors_only: false,
            slow_only: false,
            cache_hit: None,
            tx_id: None,
            statement_hash: None,
            trace_id: None,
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
    pub ring_buffer_capacity: usize,
    pub buffer_bytes: usize,
    pub max_buffer_bytes: usize,
    pub dropped_events: u64,
    pub capture_mode: QueryCaptureMode,
    pub default_capture_mode: QueryCaptureMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capture_mode_revert_at_ms: Option<u64>,
    pub param_capture_mode: ParamCaptureMode,
    pub default_param_capture_mode: ParamCaptureMode,
    pub max_param_capture_mode: ParamCaptureMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub param_capture_mode_revert_at_ms: Option<u64>,
    pub matched_count: usize,
    pub latest_id: u64,
    pub distinct_apps: Vec<String>,
    pub distinct_users: Vec<String>,
    pub slow_query_ms: u64,
}

/// Off-hot-path observability & diagnostics engine.
#[derive(Clone)]
pub struct ObservabilityEngine {
    config: ObserveConfig,
    default_capture_mode: QueryCaptureMode,
    capture_mode: Arc<AtomicU8>,
    capture_mode_revert_at_ms: Arc<AtomicU64>,
    default_param_capture_mode: ParamCaptureMode,
    max_param_capture_mode: ParamCaptureMode,
    param_capture_mode: Arc<AtomicU8>,
    param_capture_mode_revert_at_ms: Arc<AtomicU64>,
    next_id: Arc<AtomicU64>,
    total_queries: Arc<AtomicU64>,
    total_errors: Arc<AtomicU64>,
    cache_hits: Arc<AtomicU64>,
    dropped_events: Arc<AtomicU64>,
    state: Arc<RwLock<ObserveState>>,
    catalog: Option<CatalogCache>,
    tap_tx: Option<mpsc::Sender<WireTapEvent>>,
    log_sink: Option<Arc<Mutex<QueryLogSink>>>,
}

impl ObservabilityEngine {
    pub fn new(config: ObserveConfig) -> Self {
        Self::build(config, None, false)
    }

    /// Creates an isolated `ObservabilityEngine` scoped to a specific database name
    /// (ensuring isolated per-database rotating log files when `log_sink.mode = rotating_file`).
    pub fn new_for_database(config: ObserveConfig, db_name: &str, multi_db: bool) -> Self {
        Self::build(config, Some(db_name), multi_db)
    }

    fn build(config: ObserveConfig, db_name: Option<&str>, multi_db: bool) -> Self {
        let cap = config.ring_buffer_capacity.max(1);
        let default_mode = config.capture_mode;
        let max_param_mode = config.max_param_capture_mode;
        let default_param_mode = if config.param_capture_mode > max_param_mode {
            log::warn!(
                "observability.param_capture_mode ({:?}) exceeds max_param_capture_mode ({:?}); clamping to {:?}",
                config.param_capture_mode,
                max_param_mode,
                max_param_mode
            );
            max_param_mode
        } else {
            config.param_capture_mode
        };
        let log_sink = QueryLogSink::from_config(&config.log_sink, db_name, multi_db)
            .map(|s| Arc::new(Mutex::new(s)));
        Self {
            config,
            default_capture_mode: default_mode,
            capture_mode: Arc::new(AtomicU8::new(default_mode.to_u8())),
            capture_mode_revert_at_ms: Arc::new(AtomicU64::new(0)),
            default_param_capture_mode: default_param_mode,
            max_param_capture_mode: max_param_mode,
            param_capture_mode: Arc::new(AtomicU8::new(default_param_mode.to_u8())),
            param_capture_mode_revert_at_ms: Arc::new(AtomicU64::new(0)),
            next_id: Arc::new(AtomicU64::new(1)),
            total_queries: Arc::new(AtomicU64::new(0)),
            total_errors: Arc::new(AtomicU64::new(0)),
            cache_hits: Arc::new(AtomicU64::new(0)),
            dropped_events: Arc::new(AtomicU64::new(0)),
            state: Arc::new(RwLock::new(ObserveState {
                queries: VecDeque::with_capacity(cap.min(4096)),
                queries_bytes: 0,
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
            log_sink,
        }
    }

    /// Returns the startup default `QueryCaptureMode` configured for this database.
    pub fn default_capture_mode(&self) -> QueryCaptureMode {
        self.default_capture_mode
    }

    /// Lock-free read of the active `QueryCaptureMode`, atomically auto-reverting to
    /// `default_capture_mode` if an optional auto-revert deadline has expired.
    pub fn capture_mode(&self) -> QueryCaptureMode {
        self.capture_mode_at(current_unix_ms())
    }

    pub(crate) fn capture_mode_at(&self, now_ms: u64) -> QueryCaptureMode {
        let revert_at = self.capture_mode_revert_at_ms.load(Ordering::Relaxed);
        if revert_at != 0 && now_ms >= revert_at {
            if self
                .capture_mode_revert_at_ms
                .compare_exchange(revert_at, 0, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                let prev = QueryCaptureMode::from_u8(
                    self.capture_mode
                        .swap(self.default_capture_mode.to_u8(), Ordering::AcqRel),
                );
                if prev != self.default_capture_mode {
                    log::info!(
                        "Auto-reverted observability.capture_mode from {:?} back to {:?}",
                        prev,
                        self.default_capture_mode
                    );
                }
            }
        }
        QueryCaptureMode::from_u8(self.capture_mode.load(Ordering::Relaxed))
    }

    /// Returns the active auto-revert Unix timestamp in milliseconds, if any.
    pub fn capture_mode_revert_at_ms(&self) -> Option<u64> {
        let _ = self.capture_mode();
        let ts = self.capture_mode_revert_at_ms.load(Ordering::Relaxed);
        if ts == 0 { None } else { Some(ts) }
    }

    /// Dynamically updates `capture_mode` for this database with an optional auto-revert
    /// duration in seconds (`None` or `Some(0)` persists until changed again).
    /// Returns `(previous_mode, revert_at_ms)`.
    pub fn set_capture_mode(
        &self,
        mode: QueryCaptureMode,
        duration_secs: Option<u64>,
    ) -> (QueryCaptureMode, Option<u64>) {
        self.set_capture_mode_at(mode, duration_secs, current_unix_ms())
    }

    pub(crate) fn set_capture_mode_at(
        &self,
        mode: QueryCaptureMode,
        duration_secs: Option<u64>,
        now_ms: u64,
    ) -> (QueryCaptureMode, Option<u64>) {
        let prev = self.capture_mode_at(now_ms);
        let revert_at = match duration_secs {
            Some(secs) if secs > 0 && mode != self.default_capture_mode => {
                let clamped = secs.clamp(1, 86_400);
                Some(now_ms.saturating_add(clamped.saturating_mul(1000)))
            }
            _ => None,
        };
        self.capture_mode.store(mode.to_u8(), Ordering::Release);
        self.capture_mode_revert_at_ms
            .store(revert_at.unwrap_or(0), Ordering::Release);
        (prev, revert_at)
    }

    /// Returns the startup default `ParamCaptureMode` configured for this database.
    pub fn default_param_capture_mode(&self) -> ParamCaptureMode {
        self.default_param_capture_mode
    }

    /// Returns the boot-time security ceiling (`max_param_capture_mode`) for runtime toggling.
    pub fn max_param_capture_mode(&self) -> ParamCaptureMode {
        self.max_param_capture_mode
    }

    /// Lock-free read of the active `ParamCaptureMode`, atomically auto-reverting to
    /// `default_param_capture_mode` if an optional auto-revert deadline has expired.
    pub fn param_capture_mode(&self) -> ParamCaptureMode {
        self.param_capture_mode_at(current_unix_ms())
    }

    pub(crate) fn param_capture_mode_at(&self, now_ms: u64) -> ParamCaptureMode {
        let revert_at = self.param_capture_mode_revert_at_ms.load(Ordering::Relaxed);
        if revert_at != 0 && now_ms >= revert_at {
            if self
                .param_capture_mode_revert_at_ms
                .compare_exchange(revert_at, 0, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                let prev = ParamCaptureMode::from_u8(
                    self.param_capture_mode
                        .swap(self.default_param_capture_mode.to_u8(), Ordering::AcqRel),
                );
                if prev != self.default_param_capture_mode {
                    log::info!(
                        "Auto-reverted observability.param_capture_mode from {:?} back to {:?}",
                        prev,
                        self.default_param_capture_mode
                    );
                }
            }
        }
        ParamCaptureMode::from_u8(self.param_capture_mode.load(Ordering::Relaxed))
    }

    /// Returns the active auto-revert Unix timestamp in milliseconds for `param_capture_mode`, if any.
    pub fn param_capture_mode_revert_at_ms(&self) -> Option<u64> {
        let _ = self.param_capture_mode();
        let ts = self.param_capture_mode_revert_at_ms.load(Ordering::Relaxed);
        if ts == 0 { None } else { Some(ts) }
    }

    /// Dynamically updates `param_capture_mode` for this database, enforcing the boot-time
    /// `max_param_capture_mode` ceiling and optional auto-revert duration in seconds.
    pub fn set_param_capture_mode(
        &self,
        mode: ParamCaptureMode,
        duration_secs: Option<u64>,
    ) -> Result<(ParamCaptureMode, Option<u64>), &'static str> {
        self.set_param_capture_mode_at(mode, duration_secs, current_unix_ms())
    }

    pub(crate) fn set_param_capture_mode_at(
        &self,
        mode: ParamCaptureMode,
        duration_secs: Option<u64>,
        now_ms: u64,
    ) -> Result<(ParamCaptureMode, Option<u64>), &'static str> {
        if mode > self.max_param_capture_mode {
            return Err("Requested param_capture_mode exceeds configured observability.max_param_capture_mode ceiling");
        }
        let prev = self.param_capture_mode_at(now_ms);
        let revert_at = match duration_secs {
            Some(secs) if secs > 0 && mode != self.default_param_capture_mode => {
                let clamped = secs.clamp(1, 86_400);
                Some(now_ms.saturating_add(clamped.saturating_mul(1000)))
            }
            _ => None,
        };
        self.param_capture_mode
            .store(mode.to_u8(), Ordering::Release);
        self.param_capture_mode_revert_at_ms
            .store(revert_at.unwrap_or(0), Ordering::Release);
        Ok((prev, revert_at))
    }

    /// Clears all buffered queries from this database's in-memory ring buffer.
    pub fn clear_queries(&self) -> usize {
        let mut st = self.state.write();
        let cleared = st.queries.len();
        st.queries.clear();
        st.queries_bytes = 0;
        cleared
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
            if tx.try_send(ev).is_err() {
                self.dropped_events.fetch_add(1, Ordering::Relaxed);
            }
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
        self.register_external_operation_at(
            trace_id,
            operation_name,
            service,
            scalar_inputs,
            now_ms,
        );
    }

    pub(crate) fn register_external_operation_at(
        &self,
        trace_id: impl Into<String>,
        operation_name: impl Into<String>,
        service: impl Into<String>,
        scalar_inputs: impl IntoIterator<Item = String>,
        now_ms: u64,
    ) {
        let canonical_trace_id = canonicalize_trace_id(&trace_id.into());
        if canonical_trace_id.is_empty() {
            return;
        }
        let op_name = operation_name.into();
        let svc = service.into();
        let filtered_scalars: HashSet<String> = scalar_inputs
            .into_iter()
            .map(|s| s.trim().to_string())
            .filter(|s| is_high_entropy_scalar(s))
            .take(MAX_EXTERNAL_OP_SCALARS)
            .collect();

        let mut st = self.state.write();
        let ttl_ms = self.config.correlation_ttl_ms;
        if ttl_ms > 0 {
            st.external_operations
                .retain(|op| now_ms.saturating_sub(op.started_at_ms) <= ttl_ms);
        }

        // Deduplicate/merge if the same trace_id is registered multiple times
        if let Some(existing) = st
            .external_operations
            .iter_mut()
            .find(|op| op.trace_id == canonical_trace_id)
        {
            existing.started_at_ms = now_ms;
            for s in &filtered_scalars {
                if existing.scalar_values.len() >= MAX_EXTERNAL_OP_SCALARS {
                    break;
                }
                existing.scalar_values.insert(s.clone());
            }
        } else {
            if st.external_operations.len() >= 512 {
                st.external_operations.pop_front();
            }
            st.external_operations.push_back(ExternalOperationContext {
                trace_id: canonical_trace_id.clone(),
                operation_name: op_name.clone(),
                service: svc.clone(),
                started_at_ms: now_ms,
                scalar_values: filtered_scalars.clone(),
            });
        }

        // Retroactive backfill: if an async registration arrives 1-2ms after the first SQL query
        // already completed, attach correlation to recent uncorrelated queries within the tight window.
        if !filtered_scalars.is_empty() {
            for q in st.queries.iter_mut().rev() {
                if now_ms.saturating_sub(q.timestamp_ms) > RETROACTIVE_BACKFILL_WINDOW_MS {
                    break;
                }
                if q.correlation.is_some() {
                    continue;
                }
                let matched = q
                    .params
                    .iter()
                    .filter_map(|p| p.as_scalar_string())
                    .any(|val| filtered_scalars.contains(&val));
                if matched {
                    q.correlation = Some(CorrelatedContext {
                        trace_id: canonical_trace_id.clone(),
                        operation_name: op_name.clone(),
                        service: svc.clone(),
                        match_method: "causal_value_fingerprint".to_string(),
                    });
                }
            }
        }
    }

    /// Processes a wire tap event off the hot path: decodes parameters, evaluates N+1 / idle-in-tx / bloat
    /// heuristics, reconstructs error SQL (respecting `param_capture_mode`), performs optional causal
    /// value & FK correlation, enforces memory/TTL bounds, and forwards to any configured log sink.
    pub fn record_wire_event(&self, ev: WireTapEvent) -> RecordedQuery {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.total_queries.fetch_add(1, Ordering::Relaxed);
        if ev.cache_hit {
            self.cache_hits.fetch_add(1, Ordering::Relaxed);
        }
        if ev.error.is_some() {
            self.total_errors.fetch_add(1, Ordering::Relaxed);
        }

        let is_slow = ev.duration_us >= self.config.slow_query_ms * 1000;
        let has_error = ev.error.is_some();
        let active_capture_mode = self.capture_mode();
        let active_param_mode = self.param_capture_mode();
        let params_redacted = active_param_mode != ParamCaptureMode::Raw;

        // Fast short-circuit when capture_mode == Off (counters still updated above)
        if active_capture_mode == QueryCaptureMode::Off {
            return RecordedQuery {
                id,
                timestamp_ms: ev.timestamp_ms,
                client_id: ev.client_id,
                peer_addr: ev.peer_addr,
                application_name: ev.application_name,
                database: ev.database,
                user: ev.user,
                tx_id: ev.tx_id,
                statement_hash: ev.statement_hash,
                sql: String::new(),
                params: Vec::new(),
                reconstructed_sql: None,
                rows_returned: ev.rows_returned,
                wire_bytes: ev.wire_bytes,
                duration_us: ev.duration_us,
                is_slow,
                cache_hit: ev.cache_hit,
                error: ev.error,
                correlation: None,
                params_redacted,
            };
        }

        // 1. Decode $1..$N parameters transiently off-hot-path for correlation before redaction/truncation
        let raw_decoded_params =
            decode_bind_params(&ev.param_formats, &ev.raw_params, &ev.param_oids);

        let max_sql = self.config.max_sql_bytes.max(128);
        let safe_sql = match active_param_mode {
            ParamCaptureMode::None | ParamCaptureMode::Redacted => {
                truncate_utf8(&redact_sql_literals(&ev.sql), max_sql)
            }
            ParamCaptureMode::Safe => truncate_utf8(&redact_sql_literals_safe(&ev.sql), max_sql),
            ParamCaptureMode::Raw => truncate_utf8(&ev.sql, max_sql),
        };
        let (stored_params, any_param_masked) = sanitize_params(
            &ev.sql,
            &raw_decoded_params,
            active_param_mode,
            self.config.max_params_per_query,
            self.config.max_param_bytes.max(16),
        );
        let allow_reconstruct = matches!(
            active_param_mode,
            ParamCaptureMode::Safe | ParamCaptureMode::Raw
        );
        let reconstructed_sql = if allow_reconstruct && (has_error || is_slow) {
            Some(truncate_utf8(
                &reconstruct_sql_with_params(&safe_sql, &stored_params),
                max_sql,
            ))
        } else {
            None
        };
        let effective_redacted = match active_param_mode {
            ParamCaptureMode::None | ParamCaptureMode::Redacted => true,
            ParamCaptureMode::Safe => any_param_masked || safe_sql.contains("[REDACTED"),
            ParamCaptureMode::Raw => false,
        };

        let mut st = self.state.write();

        // 2. Progressive Ecosystem Correlation (uses transient decoded params before dropping them)
        let correlation = self.correlate_query(&mut st, &ev, &raw_decoded_params);

        // 3. Standalone Error Snapshot Reconstruction (respecting redaction & truncation)
        if let Some(ref wire_err) = ev.error {
            let full_sql = if !allow_reconstruct {
                safe_sql.clone()
            } else {
                reconstructed_sql.clone().unwrap_or_else(|| {
                    truncate_utf8(
                        &reconstruct_sql_with_params(&safe_sql, &stored_params),
                        max_sql,
                    )
                })
            };
            if st.error_snapshots.len() >= 256 {
                st.error_snapshots.pop_front();
            }
            st.error_snapshots.push_back(QueryErrorSnapshot {
                id,
                timestamp_ms: ev.timestamp_ms,
                client_id: ev.client_id,
                application_name: ev.application_name.clone(),
                statement_hash: ev.statement_hash.clone(),
                sql_template: safe_sql.clone(),
                reconstructed_sql: full_sql,
                params: stored_params.clone(),
                error: wire_err.clone(),
                correlation: correlation.clone(),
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
                    alert_code: spectrapg_diagnostics::PG_ALT_0002.code.to_string(),
                    alert_id,
                    timestamp_ms: ev.timestamp_ms,
                    client_id: ev.client_id,
                    peer_addr: ev.peer_addr.clone(),
                    application_name: ev.application_name.clone(),
                    tx_id,
                    idle_duration_ms: idle_ms,
                    subsequent_sql: safe_sql.clone(),
                    correlation: correlation.clone(),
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
                    alert_code: spectrapg_diagnostics::PG_ALT_0003.code.to_string(),
                    alert_id,
                    timestamp_ms: ev.timestamp_ms,
                    statement_hash: ev.statement_hash.clone(),
                    sql: safe_sql.clone(),
                    column_name: col_name,
                    column_bytes: col_bytes,
                    total_wire_bytes: ev.wire_bytes,
                    rows_returned: ev.rows_returned,
                    correlation: correlation.clone(),
                });
            }
        }

        // 6. Standalone N+1 Query Burst Detector & Shadow EXPLAIN generator for slow SELECTs
        if !ev.statement_hash.is_empty() && detect_sql_verb(&ev.sql) == "SELECT" {
            self.update_n_plus_one_detector(
                &mut st,
                &ev,
                &safe_sql,
                &stored_params,
                &correlation,
            );
            if is_slow {
                let full_select = if !allow_reconstruct {
                    strip_leading_sql_comments(&safe_sql).to_string()
                } else {
                    let raw_explain = reconstructed_sql.clone().unwrap_or_else(|| {
                        truncate_utf8(
                            &reconstruct_sql_with_params(&safe_sql, &stored_params),
                            max_sql,
                        )
                    });
                    strip_leading_sql_comments(&raw_explain).to_string()
                };
                if st.shadow_explain_candidates.len() >= 128 {
                    st.shadow_explain_candidates.pop_front();
                }
                st.shadow_explain_candidates.push_back(ShadowExplainCandidate {
                    alert_code: spectrapg_diagnostics::PG_ALT_0004.code.to_string(),
                    id,
                    timestamp_ms: ev.timestamp_ms,
                    statement_hash: ev.statement_hash.clone(),
                    duration_us: ev.duration_us,
                    explain_sql: format!(
                        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {}",
                        full_select
                    ),
                    correlation: correlation.clone(),
                });
            }
        }

        // Periodically prune stale burst_trackers so the map cannot leak memory
        if id % 256 == 0 || st.burst_trackers.len() > self.config.max_burst_trackers.max(64) {
            self.prune_burst_trackers(&mut st, ev.timestamp_ms);
        }

        let ignored = !has_error
            && !is_slow
            && is_ignored_sql(&ev.sql, &self.config.ignore_sql_prefixes);
        let should_buffer = if ignored {
            false
        } else {
            match active_capture_mode {
                QueryCaptureMode::All => true,
                QueryCaptureMode::SlowAndErrors => is_slow || has_error,
                QueryCaptureMode::Sampled => {
                    is_slow || has_error || should_sample_id(id, self.config.sample_rate)
                }
                QueryCaptureMode::Off => false,
            }
        };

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
            sql: safe_sql,
            params: stored_params,
            reconstructed_sql,
            rows_returned: ev.rows_returned,
            wire_bytes: ev.wire_bytes,
            duration_us: ev.duration_us,
            is_slow,
            cache_hit: ev.cache_hit,
            error: ev.error,
            correlation,
            params_redacted: effective_redacted,
        };

        if should_buffer {
            let max_cap = self.config.ring_buffer_capacity.max(1);
            let max_bytes = self.config.max_buffer_bytes.max(4096);
            let retention_ms = self.config.retention_secs.saturating_mul(1000);
            let entry_bytes = recorded.estimated_bytes();

            // Evict expired entries by TTL first
            if retention_ms > 0 {
                let cutoff = ev.timestamp_ms.saturating_sub(retention_ms);
                while let Some(front) = st.queries.front() {
                    if front.timestamp_ms < cutoff {
                        if let Some(removed) = st.queries.pop_front() {
                            st.queries_bytes =
                                st.queries_bytes.saturating_sub(removed.estimated_bytes());
                        }
                    } else {
                        break;
                    }
                }
            }

            // Evict oldest entries to respect both entry-count and byte-size budgets
            while st.queries.len() >= max_cap
                || (!st.queries.is_empty() && st.queries_bytes.saturating_add(entry_bytes) > max_bytes)
            {
                if let Some(removed) = st.queries.pop_front() {
                    st.queries_bytes = st.queries_bytes.saturating_sub(removed.estimated_bytes());
                } else {
                    break;
                }
            }

            st.queries_bytes = st.queries_bytes.saturating_add(entry_bytes);
            st.queries.push_back(recorded.clone());
        }

        // Release RwLock before any disk/stdout I/O in the optional log sink
        drop(st);

        if should_buffer {
            if let Some(ref sink_mutex) = self.log_sink {
                let mut sink = sink_mutex.lock();
                if sink.should_emit(is_slow, has_error) {
                    sink.emit_json(&recorded);
                }
            }
        }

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
                .cloned()
                .or_else(|| match (tags.get("controller"), tags.get("action")) {
                    (Some(ctrl), Some(act)) => Some(format!("{ctrl}.{act}")),
                    (None, Some(act)) => Some(act.clone()),
                    _ => None,
                })
                .or_else(|| tags.get("route").cloned())
                .unwrap_or_else(|| "sql_tagged_op".to_string());
            let service = tags
                .get("service")
                .or_else(|| tags.get("application"))
                .cloned()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| {
                    if ev.application_name.is_empty() {
                        "sql_client".to_string()
                    } else {
                        ev.application_name.clone()
                    }
                });
            return Some(CorrelatedContext {
                trace_id: canonicalize_trace_id(tp),
                operation_name: op,
                service,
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
                trace_id: canonicalize_trace_id(tp),
                operation_name: op,
                service: ev.application_name.clone(),
                match_method: "set_local_tag".to_string(),
            });
        }

        // C. Zero-Touch Causal Value & Foreign-Key Fingerprinting against active ExternalOperationContexts
        let ttl_ms = self.config.correlation_ttl_ms;
        if ttl_ms > 0 {
            let now_ms = ev.timestamp_ms;
            st.external_operations
                .retain(|op| now_ms.saturating_sub(op.started_at_ms) <= ttl_ms);
        }

        let param_scalars: HashSet<String> = decoded_params
            .iter()
            .filter_map(|p| p.as_scalar_string())
            .filter(|s| is_high_entropy_scalar(s))
            .collect();

        if param_scalars.is_empty() {
            return None;
        }

        // Score all non-expired operations by (matched_distinct_scalars, started_at_ms) so
        // higher-specificity matches beat single-scalar collisions under concurrent traffic.
        let mut best_idx: Option<usize> = None;
        let mut best_score: (usize, u64) = (0, 0);
        for (idx, op_ctx) in st.external_operations.iter().enumerate() {
            let match_count = param_scalars
                .iter()
                .filter(|val| op_ctx.scalar_values.contains(*val))
                .count();
            if match_count > 0 {
                let score = (match_count, op_ctx.started_at_ms);
                if score >= best_score {
                    best_score = score;
                    best_idx = Some(idx);
                }
            }
        }

        if let Some(idx) = best_idx {
            if let Some(op_ctx) = st.external_operations.get_mut(idx) {
                // Propagate returned first-row key/ID scalar values (PK/FK columns resolved via
                // `spectrapg-catalog`, or `id`/`*_id`/`*_uuid` columns) into the operation's
                // causal set so downstream queries in the same request automatically chain.
                let cat_snap = self.catalog.as_ref().map(|c| c.snapshot());
                for (col_idx, cell_opt) in ev.sample_first_row.iter().enumerate() {
                    if let Some(cell_bytes) = cell_opt {
                        let field_meta = ev.row_fields.get(col_idx);
                        let (fmt, oid) = field_meta
                            .map(|f| (f.format_code, f.type_oid))
                            .unwrap_or((0, 0));

                        let is_key_or_id = match (cat_snap.as_deref(), field_meta) {
                            (Some(cat), Some(f)) if f.table_oid != 0 => cat
                                .get_table_by_oid(f.table_oid)
                                .map(|tbl| {
                                    tbl.primary_keys.contains(&f.name)
                                        || tbl.foreign_keys.iter().any(|fk| fk.source_column == f.name)
                                        || f.name == "id"
                                        || f.name.ends_with("_id")
                                        || f.name.ends_with("_uuid")
                                })
                                .unwrap_or_else(|| {
                                    f.name == "id"
                                        || f.name.ends_with("_id")
                                        || f.name.ends_with("_uuid")
                                }),
                            (_, Some(f)) => {
                                f.name == "id"
                                    || f.name.ends_with("_id")
                                    || f.name.ends_with("_uuid")
                            }
                            _ => false,
                        };

                        if is_key_or_id && op_ctx.scalar_values.len() < MAX_EXTERNAL_OP_SCALARS {
                            let decoded_col = decode_wire_value(cell_bytes, fmt, oid);
                            if let Some(s) = decoded_col.as_scalar_string() {
                                if is_high_entropy_scalar(&s) {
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

    fn prune_burst_trackers(&self, st: &mut ObserveState, now_ms: u64) {
        let stale_ms = self.config.burst_window_ms.saturating_mul(10).max(5_000);
        st.burst_trackers
            .retain(|_, entry| now_ms.saturating_sub(entry.window_start_ms) <= stale_ms);

        let max_trackers = self.config.max_burst_trackers.max(64);
        if st.burst_trackers.len() > max_trackers {
            let excess = st.burst_trackers.len() - max_trackers;
            let mut oldest: Vec<((u64, String), u64)> = st
                .burst_trackers
                .iter()
                .map(|(k, v)| (k.clone(), v.window_start_ms))
                .collect();
            oldest.sort_by_key(|(_, ts)| *ts);
            for (k, _) in oldest.into_iter().take(excess) {
                st.burst_trackers.remove(&k);
            }
        }
    }

    fn update_n_plus_one_detector(
        &self,
        st: &mut ObserveState,
        ev: &WireTapEvent,
        safe_sql: &str,
        stored_params: &[DecodedValue],
        correlation: &Option<CorrelatedContext>,
    ) {
        let key = (ev.client_id, ev.statement_hash.clone());
        let first_param_str = stored_params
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
            let recommendation = build_batch_recommendation(safe_sql);
            let alert = NPlusOneAlert {
                alert_code: spectrapg_diagnostics::PG_ALT_0001.code.to_string(),
                alert_id,
                timestamp_ms: ev.timestamp_ms,
                client_id: ev.client_id,
                peer_addr: ev.peer_addr.clone(),
                application_name: ev.application_name.clone(),
                tx_id: ev.tx_id,
                statement_hash: ev.statement_hash.clone(),
                sql_template: safe_sql.to_string(),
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
        let active_mode = self.capture_mode();
        let revert_at_ms = self.capture_mode_revert_at_ms();
        let active_param_mode = self.param_capture_mode();
        let param_revert_at_ms = self.param_capture_mode_revert_at_ms();
        let recent_queries = st
            .queries
            .iter()
            .rev()
            .take(max_recent_queries)
            .cloned()
            .map(|rec| {
                project_query_record_for_mode(
                    rec,
                    active_param_mode,
                    self.config.max_params_per_query,
                    self.config.max_param_bytes,
                )
            })
            .collect();
        DiagnosticsSummary {
            total_queries: self.total_queries.load(Ordering::Relaxed),
            total_errors: self.total_errors.load(Ordering::Relaxed),
            statement_cache_hits: self.cache_hits.load(Ordering::Relaxed),
            buffer_bytes: st.queries_bytes,
            max_buffer_bytes: self.config.max_buffer_bytes,
            dropped_events: self.dropped_events.load(Ordering::Relaxed),
            capture_mode: active_mode,
            default_capture_mode: self.default_capture_mode,
            capture_mode_revert_at_ms: revert_at_ms,
            param_capture_mode: active_param_mode,
            default_param_capture_mode: self.default_param_capture_mode,
            max_param_capture_mode: self.max_param_capture_mode,
            param_capture_mode_revert_at_ms: param_revert_at_ms,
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
        let mut user_set = std::collections::BTreeSet::new();
        for q in &st.queries {
            if filter.exclude_admin && q.application_name == "spectrapg-admin-runner" {
                continue;
            }
            if !q.application_name.is_empty() {
                app_set.insert(q.application_name.clone());
            }
            if !q.user.is_empty() {
                user_set.insert(q.user.clone());
            }
        }
        let distinct_apps: Vec<String> = app_set.into_iter().collect();
        let distinct_users: Vec<String> = user_set.into_iter().collect();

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
        let user_filter = filter
            .user
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let hash_filter = filter
            .statement_hash
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let trace_filter = filter
            .trace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(canonicalize_trace_id);

        let limit = filter.limit.clamp(1, 1000);
        let mut matched_count = 0usize;
        let mut items = Vec::with_capacity(limit.min(total_buffered));

        let active_mode = self.capture_mode();
        let revert_at_ms = self.capture_mode_revert_at_ms();
        let active_param_mode = self.param_capture_mode();
        let param_revert_at_ms = self.param_capture_mode_revert_at_ms();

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
            if let Some(user) = user_filter {
                if q.user != user {
                    continue;
                }
            }
            if let Some(hash) = hash_filter {
                if q.statement_hash != hash {
                    continue;
                }
            }
            if let Some(ref trace_id) = trace_filter {
                let matched_trace = q
                    .correlation
                    .as_ref()
                    .map(|c| c.trace_id.as_str() == trace_id.as_str())
                    .unwrap_or(false);
                if !matched_trace {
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
                let matches_user = q.user.to_ascii_lowercase().contains(needle);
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
                    || matches_user
                    || matches_err
                    || matches_corr
                    || matches_params)
                {
                    continue;
                }
            }

            matched_count += 1;
            if items.len() < limit {
                let mut cloned = project_query_record_for_mode(
                    q.clone(),
                    active_param_mode,
                    self.config.max_params_per_query,
                    self.config.max_param_bytes,
                );
                if cloned.reconstructed_sql.is_none()
                    && !cloned.params_redacted
                    && matches!(active_param_mode, ParamCaptureMode::Safe | ParamCaptureMode::Raw)
                {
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
            ring_buffer_capacity: self.config.ring_buffer_capacity,
            buffer_bytes: st.queries_bytes,
            max_buffer_bytes: self.config.max_buffer_bytes,
            dropped_events: self.dropped_events.load(Ordering::Relaxed),
            capture_mode: active_mode,
            default_capture_mode: self.default_capture_mode,
            capture_mode_revert_at_ms: revert_at_ms,
            param_capture_mode: active_param_mode,
            default_param_capture_mode: self.default_param_capture_mode,
            max_param_capture_mode: self.max_param_capture_mode,
            param_capture_mode_revert_at_ms: param_revert_at_ms,
            matched_count,
            latest_id,
            distinct_apps,
            distinct_users,
            slow_query_ms: self.config.slow_query_ms,
        }
    }

    /// Returns a rich causal correlation overview across buffered queries and active registered operations.
    pub fn correlation_overview(&self, database: Option<&str>) -> CorrelationOverview {
        let st = self.state.read();
        let active_param_mode = self.param_capture_mode();
        let show_scalars = matches!(
            active_param_mode,
            ParamCaptureMode::Safe | ParamCaptureMode::Raw
        );

        let mut total_buffered_queries = 0usize;
        let mut correlated_queries = 0usize;
        let mut by_method = CorrelationMethodCounts::default();

        // Accumulate per-trace SQL rollups keyed by trace_id
        struct TraceAcc {
            trace_id: String,
            operation_name: String,
            service: String,
            methods: std::collections::BTreeSet<String>,
            query_count: usize,
            error_count: usize,
            slow_count: usize,
            total_duration_us: u64,
            first_seen_ms: u64,
            last_seen_ms: u64,
            scalar_count: usize,
            active: bool,
        }
        let mut trace_map: HashMap<String, TraceAcc> = HashMap::new();

        for q in &st.queries {
            if q.application_name == "spectrapg-admin-runner" {
                continue;
            }
            total_buffered_queries += 1;
            if let Some(ref corr) = q.correlation {
                correlated_queries += 1;
                match corr.match_method.as_str() {
                    "causal_value_fingerprint" => by_method.causal_value_fingerprint += 1,
                    "sqlcommenter_tag" => by_method.sqlcommenter_tag += 1,
                    "set_local_tag" => by_method.set_local_tag += 1,
                    _ => by_method.other += 1,
                }
                let entry = trace_map
                    .entry(corr.trace_id.clone())
                    .or_insert_with(|| TraceAcc {
                        trace_id: corr.trace_id.clone(),
                        operation_name: corr.operation_name.clone(),
                        service: corr.service.clone(),
                        methods: std::collections::BTreeSet::new(),
                        query_count: 0,
                        error_count: 0,
                        slow_count: 0,
                        total_duration_us: 0,
                        first_seen_ms: q.timestamp_ms,
                        last_seen_ms: q.timestamp_ms,
                        scalar_count: 0,
                        active: false,
                    });
                entry.methods.insert(corr.match_method.clone());
                entry.query_count += 1;
                if q.error.is_some() {
                    entry.error_count += 1;
                }
                if q.is_slow {
                    entry.slow_count += 1;
                }
                entry.total_duration_us = entry.total_duration_us.saturating_add(q.duration_us);
                if q.timestamp_ms < entry.first_seen_ms {
                    entry.first_seen_ms = q.timestamp_ms;
                }
                if q.timestamp_ms > entry.last_seen_ms {
                    entry.last_seen_ms = q.timestamp_ms;
                }
            }
        }

        let mut active_operations = Vec::with_capacity(st.external_operations.len());
        for op in st.external_operations.iter().rev() {
            let scalar_count = op.scalar_values.len();
            let scalar_preview = if show_scalars {
                let mut vals: Vec<String> = op.scalar_values.iter().cloned().collect();
                vals.sort();
                vals.truncate(8);
                vals
            } else {
                Vec::new()
            };

            let entry = trace_map
                .entry(op.trace_id.clone())
                .or_insert_with(|| TraceAcc {
                    trace_id: op.trace_id.clone(),
                    operation_name: op.operation_name.clone(),
                    service: op.service.clone(),
                    methods: std::collections::BTreeSet::new(),
                    query_count: 0,
                    error_count: 0,
                    slow_count: 0,
                    total_duration_us: 0,
                    first_seen_ms: op.started_at_ms,
                    last_seen_ms: op.started_at_ms,
                    scalar_count,
                    active: true,
                });
            entry.active = true;
            entry.scalar_count = entry.scalar_count.max(scalar_count);
            if op.started_at_ms > entry.last_seen_ms {
                entry.last_seen_ms = op.started_at_ms;
            }
            if entry.first_seen_ms == 0 || op.started_at_ms < entry.first_seen_ms {
                entry.first_seen_ms = op.started_at_ms;
            }

            active_operations.push(ActiveExternalOperationSummary {
                trace_id: op.trace_id.clone(),
                operation_name: op.operation_name.clone(),
                service: op.service.clone(),
                started_at_ms: op.started_at_ms,
                scalar_count,
                scalar_preview,
                matched_queries: entry.query_count,
            });
        }

        let mut traces: Vec<CorrelatedTraceSummary> = trace_map
            .into_values()
            .map(|acc| CorrelatedTraceSummary {
                trace_id: acc.trace_id,
                operation_name: acc.operation_name,
                service: acc.service,
                match_methods: acc.methods.into_iter().collect(),
                query_count: acc.query_count,
                error_count: acc.error_count,
                slow_count: acc.slow_count,
                total_duration_us: acc.total_duration_us,
                first_seen_ms: acc.first_seen_ms,
                last_seen_ms: acc.last_seen_ms,
                scalar_count: acc.scalar_count,
                active: acc.active,
            })
            .collect();
        traces.sort_by(|a, b| {
            b.last_seen_ms
                .cmp(&a.last_seen_ms)
                .then_with(|| b.query_count.cmp(&a.query_count))
        });

        let correlation_rate_pct = if total_buffered_queries > 0 {
            ((correlated_queries as f64 / total_buffered_queries as f64) * 1000.0).round() / 10.0
        } else {
            0.0
        };

        CorrelationOverview {
            database: database.map(|s| s.to_string()),
            total_buffered_queries,
            correlated_queries,
            correlation_rate_pct,
            active_operations_count: st.external_operations.len(),
            max_active_operations: 512,
            by_method,
            traces,
            active_operations,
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
        let buffer_bytes = st.queries_bytes;
        let dropped = self.dropped_events.load(Ordering::Relaxed);

        format!(
            "# HELP spectrapg_queries_total Total SQL queries observed on the PGv3 wire\n\
             # TYPE spectrapg_queries_total counter\n\
             spectrapg_queries_total {}\n\
             # HELP spectrapg_query_errors_total Total PostgreSQL ErrorResponse frames observed\n\
             # TYPE spectrapg_query_errors_total counter\n\
             spectrapg_query_errors_total {}\n\
             # HELP spectrapg_statement_cache_hits_total Global prepared statement cache hits (SPECTRA_*)\n\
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
             # HELP spectrapg_observe_buffer_bytes Estimated in-memory query ring buffer bytes\n\
             # TYPE spectrapg_observe_buffer_bytes gauge\n\
             spectrapg_observe_buffer_bytes {}\n\
             # HELP spectrapg_observe_dropped_events_total Wire tap events dropped due to channel backpressure\n\
             # TYPE spectrapg_observe_dropped_events_total counter\n\
             spectrapg_observe_dropped_events_total {}\n\
             # HELP spectrapg_active_backends Currently checked-out PostgreSQL backend connections\n\
             # TYPE spectrapg_active_backends gauge\n\
             spectrapg_active_backends {}\n\
             # HELP spectrapg_idle_backends Currently idle PostgreSQL backend connections\n\
             # TYPE spectrapg_idle_backends gauge\n\
             spectrapg_idle_backends {}\n",
            total_q,
            total_err,
            cache_hits,
            n_plus_one,
            idle_tx,
            bloat,
            buffer_bytes,
            dropped,
            active_backends,
            idle_backends
        )
    }

    /// Returns `(buffer_bytes, dropped_events)` for multi-database Prometheus export.
    pub fn buffer_metrics(&self) -> (usize, u64) {
        let st = self.state.read();
        (st.queries_bytes, self.dropped_events.load(Ordering::Relaxed))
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
        let mut total_buf_bytes = 0usize;
        let mut total_dropped = 0u64;

        let mut per_db_obs = Vec::with_capacity(engines_guard.len());
        for (db, eng) in engines_guard.iter() {
            let (q, err, hits, n1, idle_tx, bloat) = eng.prometheus_counters();
            let (buf_bytes, dropped) = eng.buffer_metrics();
            total_q += q;
            total_err += err;
            total_hits += hits;
            total_n1 += n1;
            total_idle_tx += idle_tx;
            total_bloat += bloat;
            total_buf_bytes += buf_bytes;
            total_dropped += dropped;
            per_db_obs.push((db.clone(), q, err, hits, n1, idle_tx, bloat, buf_bytes, dropped));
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
             # HELP spectrapg_statement_cache_hits_total Global prepared statement cache hits (SPECTRA_*)\n\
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
             # HELP spectrapg_observe_buffer_bytes Total in-memory query ring buffer bytes across databases\n\
             # TYPE spectrapg_observe_buffer_bytes gauge\n\
             spectrapg_observe_buffer_bytes {}\n\
             # HELP spectrapg_observe_dropped_events_total Total wire tap events dropped due to backpressure\n\
             # TYPE spectrapg_observe_dropped_events_total counter\n\
             spectrapg_observe_dropped_events_total {}\n\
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
            total_buf_bytes,
            total_dropped,
            total_active_backends,
            total_idle_backends
        );

        if !per_db_obs.is_empty() {
            out.push_str("# HELP spectrapg_pool_queries_total Per-database SQL queries observed\n");
            out.push_str("# TYPE spectrapg_pool_queries_total counter\n");
            for (db, q, _, _, _, _, _, _, _) in &per_db_obs {
                out.push_str(&format!(
                    "spectrapg_pool_queries_total{{database=\"{}\"}} {}\n",
                    escape_prom_label(db),
                    q
                ));
            }
            out.push_str("# HELP spectrapg_pool_query_errors_total Per-database PostgreSQL ErrorResponse frames\n");
            out.push_str("# TYPE spectrapg_pool_query_errors_total counter\n");
            for (db, _, err, _, _, _, _, _, _) in &per_db_obs {
                out.push_str(&format!(
                    "spectrapg_pool_query_errors_total{{database=\"{}\"}} {}\n",
                    escape_prom_label(db),
                    err
                ));
            }
            out.push_str("# HELP spectrapg_pool_statement_cache_hits_total Per-database prepared statement cache hits\n");
            out.push_str("# TYPE spectrapg_pool_statement_cache_hits_total counter\n");
            for (db, _, _, hits, _, _, _, _, _) in &per_db_obs {
                out.push_str(&format!(
                    "spectrapg_pool_statement_cache_hits_total{{database=\"{}\"}} {}\n",
                    escape_prom_label(db),
                    hits
                ));
            }
            out.push_str("# HELP spectrapg_pool_observe_buffer_bytes Per-database in-memory query ring buffer bytes\n");
            out.push_str("# TYPE spectrapg_pool_observe_buffer_bytes gauge\n");
            for (db, _, _, _, _, _, _, buf_bytes, _) in &per_db_obs {
                out.push_str(&format!(
                    "spectrapg_pool_observe_buffer_bytes{{database=\"{}\"}} {}\n",
                    escape_prom_label(db),
                    buf_bytes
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

/// Truncates a UTF-8 string safely on a character boundary so it never exceeds `max_bytes`.
pub fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    const SUFFIX: &str = "… [truncated]";
    if max_bytes <= SUFFIX.len() {
        let mut end = max_bytes.min(s.len());
        while end > 0 && !s.is_char_boundary(end) {
            end -= 1;
        }
        return s[..end].to_string();
    }
    let mut end = max_bytes - SUFFIX.len();
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{}", &s[..end], SUFFIX)
}

/// Redacts single-quoted SQL string literals (`'...'`, respecting escaped `''`) to `'[REDACTED]'`
/// so simple-query protocol statements do not leak PII or secrets when redaction is enabled.
pub fn redact_sql_literals(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            out.push_str("'[REDACTED]'");
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2; // escaped single quote ''
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
        } else {
            let ch = sql[i..].chars().next().unwrap_or('\0');
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    out
}

const SENSITIVE_SQL_KEYWORDS: &[&str] = &[
    "password",
    "passwd",
    "pwd",
    "secret",
    "token",
    "api_key",
    "apikey",
    "auth",
    "bearer",
    "jwt",
    "session",
    "cookie",
    "credential",
    "private_key",
    "ssn",
    "credit_card",
    "card_number",
    "cvv",
    "salt",
    "hash",
];

fn contains_sensitive_keyword(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    SENSITIVE_SQL_KEYWORDS.iter().any(|kw| lower.contains(kw))
}

fn is_sensitive_text_value(val: &str) -> bool {
    let trimmed = val.trim();
    if trimmed.len() > 64 {
        return true;
    }
    // Email-like pattern: local@domain.tld
    if let Some((local, domain)) = trimmed.split_once('@') {
        if !local.is_empty() && domain.contains('.') && !trimmed.contains(' ') {
            return true;
        }
    }
    // JWT pattern: eyJ<base64>.<base64>.<base64>
    if trimmed.starts_with("eyJ") && trimmed.matches('.').count() == 2 {
        return true;
    }
    // Password hash prefixes (Argon2, bcrypt, scrypt, pbkdf2)
    if trimmed.starts_with("$argon2")
        || trimmed.starts_with("$2a$")
        || trimmed.starts_with("$2b$")
        || trimmed.starts_with("$2y$")
        || trimmed.starts_with("$scrypt$")
        || trimmed.starts_with("$pbkdf2")
    {
        return true;
    }
    // Common secret/token prefixes
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("bearer ")
        || lower.starts_with("basic ")
        || trimmed.starts_with("sk_")
        || trimmed.starts_with("pk_")
        || trimmed.starts_with("ghp_")
        || trimmed.starts_with("gho_")
        || trimmed.starts_with("xoxb-")
        || trimmed.starts_with("AKIA")
    {
        return true;
    }
    false
}

/// Returns only the immediate SQL predicate/assignment context preceding `pos`
/// (stopping at clause/list separators like `,`, `;`, `(`, `)`, `AND`, `OR`, `WHERE`, `SET`)
/// so a sensitive column in one clause does not falsely taint a neighboring clause.
fn immediate_sql_lhs(sql: &str, pos: usize) -> &str {
    let mut start = pos.saturating_sub(64);
    while start > 0 && !sql.is_char_boundary(start) {
        start -= 1;
    }
    let window = &sql[start..pos];
    let lower = window.to_ascii_lowercase();
    let mut cut = 0usize;
    for sep in [",", ";", "(", ")"] {
        if let Some(idx) = window.rfind(sep) {
            cut = cut.max(idx + sep.len());
        }
    }
    for kw in [" and ", " or ", " where ", " set "] {
        if let Some(idx) = lower.rfind(kw) {
            cut = cut.max(idx + kw.len());
        }
    }
    &window[cut..]
}

/// Checks if `INSERT INTO <table> (<col1>, <col2>, ...) VALUES (<v1>, <v2>, ...)`
/// binds `$<one_based_idx>` to a column whose name matches a sensitive keyword.
fn is_param_sensitive_in_insert_columns(sql: &str, one_based_idx: usize) -> bool {
    let lower = sql.to_ascii_lowercase();
    let Some(insert_pos) = lower.find("insert") else {
        return false;
    };
    let rest = &sql[insert_pos..];
    let rest_lower = &lower[insert_pos..];
    let Some(values_pos) = rest_lower.find("values") else {
        return false;
    };
    let before_values = &rest[..values_pos];
    let Some(col_open) = before_values.find('(') else {
        return false;
    };
    let Some(col_close) = before_values.rfind(')') else {
        return false;
    };
    if col_close <= col_open {
        return false;
    }
    let cols: Vec<&str> = before_values[col_open + 1..col_close]
        .split(',')
        .map(|s| s.trim().trim_matches('"'))
        .collect();

    let after_values = &rest[values_pos + "values".len()..];
    let Some(val_open) = after_values.find('(') else {
        return false;
    };
    // Find matching closing paren for the first VALUES tuple
    let mut depth = 0usize;
    let mut val_close = None;
    for (i, ch) in after_values[val_open..].char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    val_close = Some(val_open + i);
                    break;
                }
            }
            _ => {}
        }
    }
    let Some(val_close) = val_close else {
        return false;
    };
    let needle = format!("${}", one_based_idx);
    let vals: Vec<&str> = after_values[val_open + 1..val_close]
        .split(',')
        .map(str::trim)
        .collect();

    for (idx, val_expr) in vals.iter().enumerate() {
        if let Some(pos) = val_expr.find(&needle) {
            let after = pos + needle.len();
            let next_is_digit = val_expr
                .as_bytes()
                .get(after)
                .map(|b| b.is_ascii_digit())
                .unwrap_or(false);
            if !next_is_digit {
                if let Some(col_name) = cols.get(idx) {
                    if contains_sensitive_keyword(col_name) {
                        return true;
                    }
                }
            }
        }
    }
    false
}

/// Checks if a `$N` placeholder (1-based) appears near a sensitive SQL column/identifier.
fn is_param_index_sensitive_in_sql(sql: &str, one_based_idx: usize) -> bool {
    if is_param_sensitive_in_insert_columns(sql, one_based_idx) {
        return true;
    }
    let needle = format!("${}", one_based_idx);
    let mut search_from = 0;
    while let Some(pos) = sql[search_from..].find(&needle) {
        let abs = search_from + pos;
        let after_idx = abs + needle.len();
        // Ensure `$1` doesn't match `$10`
        let next_is_digit = sql
            .as_bytes()
            .get(after_idx)
            .map(|b| b.is_ascii_digit())
            .unwrap_or(false);
        if !next_is_digit {
            if contains_sensitive_keyword(immediate_sql_lhs(sql, abs)) {
                return true;
            }
        }
        search_from = after_idx;
        if search_from >= sql.len() {
            break;
        }
    }
    false
}

/// Smart literal redaction for `ParamCaptureMode::Safe`: keeps short, non-sensitive literals
/// (e.g. `'active'`, `'pending'`) visible while masking sensitive columns, emails, JWTs,
/// API keys, and strings longer than 64 bytes.
pub fn redact_sql_literals_safe(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            let lit_start = i;
            i += 1;
            let content_start = i;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            let content_end = i.min(bytes.len());
            let content = &sql[content_start..content_end];
            if i < bytes.len() && bytes[i] == b'\'' {
                i += 1;
            }
            let sensitive_ctx = contains_sensitive_keyword(immediate_sql_lhs(sql, lit_start));
            if sensitive_ctx || is_sensitive_text_value(content) {
                out.push_str("'[REDACTED]'");
            } else {
                out.push_str(&sql[lit_start..i]);
            }
        } else {
            let ch = sql[i..].chars().next().unwrap_or('\0');
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    out
}

/// Retroactively applies `mode` to an already-buffered `QueryRecord` on read.
///
/// When an operator dials `param_capture_mode` to a stricter level (e.g., `raw -> safe`
/// or `safe -> redacted`/`none`), previously captured queries in the ring buffer are
/// immediately projected through the stricter filter instead of leaking older values.
fn project_query_record_for_mode(
    mut rec: RecordedQuery,
    mode: ParamCaptureMode,
    max_params: usize,
    max_param_bytes: usize,
) -> RecordedQuery {
    match mode {
        ParamCaptureMode::Raw => rec,
        ParamCaptureMode::None => {
            let had_params = !rec.params.is_empty();
            rec.sql = redact_sql_literals(&rec.sql);
            rec.params.clear();
            rec.params_redacted = rec.params_redacted || had_params;
            rec.reconstructed_sql = None;
            rec
        }
        ParamCaptureMode::Redacted => {
            rec.sql = redact_sql_literals(&rec.sql);
            let (params, masked) =
                sanitize_params(&rec.sql, &rec.params, mode, max_params, max_param_bytes);
            rec.params = params;
            rec.params_redacted = rec.params_redacted || masked;
            rec.reconstructed_sql = None;
            rec
        }
        ParamCaptureMode::Safe => {
            rec.sql = redact_sql_literals_safe(&rec.sql);
            let (params, masked) =
                sanitize_params(&rec.sql, &rec.params, mode, max_params, max_param_bytes);
            rec.params = params;
            rec.params_redacted = rec.params_redacted || masked;
            if rec.reconstructed_sql.is_some() {
                rec.reconstructed_sql = if rec.params.is_empty() {
                    Some(rec.sql.clone())
                } else {
                    Some(reconstruct_sql_with_params(&rec.sql, &rec.params))
                };
            }
            rec
        }
    }
}

fn sanitize_params(
    sql: &str,
    decoded: &[DecodedValue],
    mode: ParamCaptureMode,
    max_params: usize,
    max_param_bytes: usize,
) -> (Vec<DecodedValue>, bool) {
    match mode {
        ParamCaptureMode::None => (Vec::new(), !decoded.is_empty()),
        ParamCaptureMode::Redacted => (
            decoded
                .iter()
                .take(max_params)
                .map(|p| {
                    let kind = match p {
                        DecodedValue::Null => "null",
                        DecodedValue::Bool(_) => "bool",
                        DecodedValue::Int(_) => "int",
                        DecodedValue::Float(_) => "float",
                        DecodedValue::Text(_) => "text",
                        DecodedValue::Uuid(_) => "uuid",
                        DecodedValue::Timestamp(_) => "timestamp",
                        DecodedValue::Json(_) => "json",
                        DecodedValue::BytesHex(_) => "bytes",
                    };
                    DecodedValue::Text(format!("[REDACTED:{}]", kind))
                })
                .collect(),
            !decoded.is_empty(),
        ),
        ParamCaptureMode::Safe => {
            let mut any_masked = false;
            let params = decoded
                .iter()
                .take(max_params)
                .enumerate()
                .map(|(idx, p)| {
                    if is_param_index_sensitive_in_sql(sql, idx + 1) {
                        any_masked = true;
                        return DecodedValue::Text("[REDACTED:sensitive]".to_string());
                    }
                    match p {
                        DecodedValue::Null
                        | DecodedValue::Bool(_)
                        | DecodedValue::Int(_)
                        | DecodedValue::Float(_)
                        | DecodedValue::Uuid(_)
                        | DecodedValue::Timestamp(_) => p.clone(),
                        DecodedValue::Text(s) => {
                            if is_sensitive_text_value(s) {
                                any_masked = true;
                                DecodedValue::Text("[REDACTED:text]".to_string())
                            } else {
                                DecodedValue::Text(truncate_utf8(s, max_param_bytes))
                            }
                        }
                        DecodedValue::Json(_) => {
                            any_masked = true;
                            DecodedValue::Text("[REDACTED:json]".to_string())
                        }
                        DecodedValue::BytesHex(_) => {
                            any_masked = true;
                            DecodedValue::Text("[REDACTED:bytes]".to_string())
                        }
                    }
                })
                .collect();
            (params, any_masked)
        }
        ParamCaptureMode::Raw => (
            decoded
                .iter()
                .take(max_params)
                .map(|p| match p {
                    DecodedValue::Text(s) => DecodedValue::Text(truncate_utf8(s, max_param_bytes)),
                    DecodedValue::BytesHex(h) => {
                        DecodedValue::BytesHex(truncate_utf8(h, max_param_bytes))
                    }
                    DecodedValue::Json(v) => {
                        let s = v.to_string();
                        if s.len() > max_param_bytes {
                            DecodedValue::Text(truncate_utf8(&s, max_param_bytes))
                        } else {
                            DecodedValue::Json(v.clone())
                        }
                    }
                    other => other.clone(),
                })
                .collect(),
            false,
        ),
    }
}

fn is_ignored_sql(sql: &str, prefixes: &[String]) -> bool {
    if prefixes.is_empty() {
        return false;
    }
    let trimmed = strip_leading_sql_comments(sql);
    prefixes.iter().any(|p| {
        let p = p.trim();
        !p.is_empty()
            && trimmed.len() >= p.len()
            && trimmed
                .get(..p.len())
                .map(|head| head.eq_ignore_ascii_case(p))
                .unwrap_or(false)
            && trimmed
                .as_bytes()
                .get(p.len())
                .map(|b| !b.is_ascii_alphanumeric() && *b != b'_')
                .unwrap_or(true)
    })
}

fn should_sample_id(id: u64, rate: f64) -> bool {
    let clamped = rate.clamp(0.0, 1.0);
    if clamped <= 0.0 {
        return false;
    }
    if clamped >= 1.0 {
        return true;
    }
    // SplitMix64 hash for uniform, lock-free deterministic sampling
    let mut z = id.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    let frac = (z as f64) / (u64::MAX as f64);
    frac < clamped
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
                "SPECTRA_1122334455667788",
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
            "SPECTRA_order",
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
            "SPECTRA_cust",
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
        let engine = ObservabilityEngine::new(ObserveConfig {
            param_capture_mode: ParamCaptureMode::Raw,
            ..Default::default()
        });
        let mut ev = base_event(
            2,
            None,
            "SPECTRA_ins",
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
            "SPECTRA_slow_bloat",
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
            param_capture_mode: ParamCaptureMode::Raw,
            ignore_sql_prefixes: vec![],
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

    #[test]
    fn test_default_param_redaction_and_literal_masking() {
        // 1. Default Safe mode preserves non-sensitive scalars & short safe literals,
        //    while redacting emails, sensitive columns (password/token), and long/opaque values.
        let safe_engine = ObservabilityEngine::new(ObserveConfig::default());
        let mut ev = base_event(
            1,
            None,
            "H_SAFE",
            "SELECT * FROM users WHERE id = $1 AND email = $2 AND password_hash = $3 AND status = 'active' AND api_token = 'tok_123'",
        );
        ev.param_oids = vec![OID_INT8, OID_TEXT, OID_TEXT];
        ev.param_formats = vec![0, 0, 0];
        ev.raw_params = vec![
            Some(Bytes::from_static(b"42")),
            Some(Bytes::from_static(b"secret@example.com")),
            Some(Bytes::from_static(b"hunter2")),
        ];
        ev.duration_us = 250_000; // slow
        ev.error = Some(PgWireError {
            severity: "ERROR".to_string(),
            code: "42501".to_string(),
            message: "permission denied".to_string(),
            detail: None,
            hint: None,
        });

        let rec = safe_engine.record_wire_event(ev);
        assert!(rec.params_redacted);
        assert!(rec.sql.contains("'active'"));
        assert!(!rec.sql.contains("tok_123"));
        assert_eq!(rec.params[0], DecodedValue::Int(42));
        assert_eq!(rec.params[1], DecodedValue::Text("[REDACTED:text]".to_string()));
        assert_eq!(
            rec.params[2],
            DecodedValue::Text("[REDACTED:sensitive]".to_string())
        );
        let diag = safe_engine.diagnostics_summary(10);
        assert!(diag.recent_errors[0].reconstructed_sql.contains("id = 42"));
        assert!(!diag.recent_errors[0].reconstructed_sql.contains("secret@example.com"));
        assert!(!diag.recent_errors[0].reconstructed_sql.contains("hunter2"));
        assert!(!diag.shadow_explain_candidates[0].explain_sql.contains("secret@example.com"));

        // 2. Strict Redacted mode masks EVERY param & literal and omits reconstructed_sql
        let strict_engine = ObservabilityEngine::new(ObserveConfig {
            param_capture_mode: ParamCaptureMode::Redacted,
            ..Default::default()
        });
        let mut ev2 = base_event(
            2,
            None,
            "H_STRICT",
            "SELECT * FROM users WHERE id = $1 AND status = 'active'",
        );
        ev2.param_oids = vec![OID_INT8];
        ev2.raw_params = vec![Some(Bytes::from_static(b"42"))];
        let rec2 = strict_engine.record_wire_event(ev2);
        assert!(rec2.params_redacted);
        assert!(rec2.reconstructed_sql.is_none());
        assert!(!rec2.sql.contains("'active'"));
        assert_eq!(rec2.params, vec![DecodedValue::Text("[REDACTED:int]".to_string())]);
    }

    #[test]
    fn test_dynamic_param_capture_mode_dial_ceiling_and_auto_revert() {
        let engine = ObservabilityEngine::new(ObserveConfig {
            param_capture_mode: ParamCaptureMode::Redacted,
            max_param_capture_mode: ParamCaptureMode::Safe,
            ..Default::default()
        });
        assert_eq!(engine.param_capture_mode(), ParamCaptureMode::Redacted);
        assert_eq!(engine.max_param_capture_mode(), ParamCaptureMode::Safe);

        // Escalating above max_param_capture_mode (Raw > Safe) must fail
        assert!(engine.set_param_capture_mode(ParamCaptureMode::Raw, Some(60)).is_err());
        assert_eq!(engine.param_capture_mode(), ParamCaptureMode::Redacted);

        // Escalating within ceiling (Safe <= Safe) succeeds with auto-revert timer
        let (prev, revert_at) = engine
            .set_param_capture_mode_at(ParamCaptureMode::Safe, Some(120), 2_000_000)
            .unwrap();
        assert_eq!(prev, ParamCaptureMode::Redacted);
        assert_eq!(revert_at, Some(2_120_000));
        assert_eq!(engine.param_capture_mode_at(2_050_000), ParamCaptureMode::Safe);

        // Auto-reverts back to Redacted at deadline
        assert_eq!(
            engine.param_capture_mode_at(2_120_000),
            ParamCaptureMode::Redacted
        );
    }

    #[test]
    fn test_insert_column_mapping_and_retroactive_stricter_read_projection() {
        let engine = ObservabilityEngine::new(ObserveConfig {
            param_capture_mode: ParamCaptureMode::Raw,
            max_param_capture_mode: ParamCaptureMode::Raw,
            ..Default::default()
        });

        let mut ev = base_event(
            100,
            None,
            "H_AUTH_INS",
            "INSERT INTO auth_users (id, email, password_hash, status) VALUES ($1, $2, $3, $4)",
        );
        ev.param_oids = vec![OID_INT8, OID_TEXT, OID_TEXT, OID_TEXT];
        ev.raw_params = vec![
            Some(Bytes::from_static(b"42")),
            Some(Bytes::from_static(b"alice@example.com")),
            // Short 16-byte password / hash that would NOT trigger the >64B length heuristic
            Some(Bytes::from_static(b"short-pw-secret!")),
            Some(Bytes::from_static(b"active")),
        ];
        engine.record_wire_event(ev);

        // In Raw mode, query_stream returns full raw values
        let raw_page = engine.query_stream(&QueryFilter::default());
        assert_eq!(raw_page.items.len(), 1);
        assert_eq!(
            raw_page.items[0].params[2],
            DecodedValue::Text("short-pw-secret!".to_string())
        );

        // Dial down to Safe mode: already-recorded INSERT must retroactively mask password_hash ($3) & email ($2)
        let _ = engine.set_param_capture_mode(ParamCaptureMode::Safe, None).unwrap();
        let safe_page = engine.query_stream(&QueryFilter::default());
        assert_eq!(safe_page.items[0].params[0], DecodedValue::Int(42));
        assert_eq!(
            safe_page.items[0].params[1],
            DecodedValue::Text("[REDACTED:text]".to_string())
        );
        assert_eq!(
            safe_page.items[0].params[2],
            DecodedValue::Text("[REDACTED:sensitive]".to_string())
        );
        assert_eq!(
            safe_page.items[0].params[3],
            DecodedValue::Text("active".to_string())
        );
        assert!(safe_page.items[0].params_redacted);
        if let Some(ref recon) = safe_page.items[0].reconstructed_sql {
            assert!(!recon.contains("short-pw-secret!"));
            assert!(!recon.contains("alice@example.com"));
        }

        // Dial down to Redacted mode: all params masked & reconstructed_sql omitted
        let _ = engine.set_param_capture_mode(ParamCaptureMode::Redacted, None).unwrap();
        let redacted_page = engine.query_stream(&QueryFilter::default());
        assert!(redacted_page.items[0].reconstructed_sql.is_none());
        assert_eq!(
            redacted_page.items[0].params[0],
            DecodedValue::Text("[REDACTED:int]".to_string())
        );

        // Dial down to None mode: params cleared completely
        let _ = engine.set_param_capture_mode(ParamCaptureMode::None, None).unwrap();
        let none_page = engine.query_stream(&QueryFilter::default());
        assert!(none_page.items[0].params.is_empty());
        assert!(none_page.items[0].reconstructed_sql.is_none());
    }

    #[test]
    fn test_byte_budget_eviction_truncation_and_clear() {
        let engine = ObservabilityEngine::new(ObserveConfig {
            ring_buffer_capacity: 1000,
            max_buffer_bytes: 8192,
            max_sql_bytes: 256,
            retention_secs: 0,
            ..Default::default()
        });

        let huge_sql = format!("SELECT '{}'", "a".repeat(20_000));
        for i in 0..50 {
            let mut ev = base_event(i, None, "H_BIG", &huge_sql);
            ev.sql = format!("SELECT {} /* {} */", i, "x".repeat(2000));
            engine.record_wire_event(ev);
        }

        let page = engine.query_stream(&QueryFilter::default());
        assert!(page.buffer_bytes <= 8192, "buffer_bytes={} exceeded 8192", page.buffer_bytes);
        assert!(page.total_buffered < 50);
        assert!(page.items[0].sql.len() <= 256);
        assert!(page.items[0].sql.ends_with("… [truncated]"));

        let cleared = engine.clear_queries();
        assert_eq!(cleared, page.total_buffered);
        let after = engine.query_stream(&QueryFilter::default());
        assert_eq!(after.total_buffered, 0);
        assert_eq!(after.buffer_bytes, 0);
    }

    #[test]
    fn test_capture_modes_ignore_prefixes_and_burst_tracker_pruning() {
        let engine = ObservabilityEngine::new(ObserveConfig {
            capture_mode: QueryCaptureMode::SlowAndErrors,
            slow_query_ms: 50,
            max_burst_trackers: 64,
            ..Default::default()
        });

        // Fast queries should not be buffered, but counters & burst tracker pruning must work
        for i in 0..120u64 {
            let mut ev = base_event(i, None, &format!("H_{}", i), "SELECT * FROM items WHERE id = $1");
            ev.duration_us = 500; // fast
            ev.timestamp_ms = 1_700_000_000_000 + i * 1000;
            engine.record_wire_event(ev);
        }

        // One slow query should be buffered
        let mut slow = base_event(999, None, "H_SLOW", "SELECT * FROM orders");
        slow.duration_us = 100_000;
        slow.timestamp_ms = 1_700_000_200_000;
        engine.record_wire_event(slow);

        let page = engine.query_stream(&QueryFilter::default());
        assert_eq!(page.total_buffered, 1);
        assert_eq!(page.items[0].statement_hash, "H_SLOW");
        let diag = engine.diagnostics_summary(10);
        assert_eq!(diag.total_queries, 121);
        assert!(engine.state.read().burst_trackers.len() <= 64);

        // Ignored prefix (SELECT 1) should be skipped in All mode when fast & non-error
        let all_engine = ObservabilityEngine::new(ObserveConfig::default());
        let mut hc = base_event(1, None, "H_HC", "SELECT 1");
        hc.duration_us = 100;
        all_engine.record_wire_event(hc);
        assert_eq!(all_engine.query_stream(&QueryFilter::default()).total_buffered, 0);
    }

    #[test]
    fn test_dynamic_capture_mode_toggle_and_auto_revert() {
        let engine = ObservabilityEngine::new(ObserveConfig {
            capture_mode: QueryCaptureMode::SlowAndErrors,
            ..Default::default()
        });
        assert_eq!(engine.default_capture_mode(), QueryCaptureMode::SlowAndErrors);
        assert_eq!(engine.capture_mode(), QueryCaptureMode::SlowAndErrors);

        // Temporarily switch to All for 60s at t=1_000_000ms
        let (prev, revert_at) =
            engine.set_capture_mode_at(QueryCaptureMode::All, Some(60), 1_000_000);
        assert_eq!(prev, QueryCaptureMode::SlowAndErrors);
        assert_eq!(revert_at, Some(1_060_000));
        assert_eq!(engine.capture_mode_at(1_030_000), QueryCaptureMode::All);

        // At t=1_060_000ms, reading capture_mode atomically reverts back to SlowAndErrors
        assert_eq!(
            engine.capture_mode_at(1_060_000),
            QueryCaptureMode::SlowAndErrors
        );
        assert_eq!(engine.capture_mode_revert_at_ms.load(Ordering::Relaxed), 0);

        // Toggle to Off indefinitely and verify fast queries are not buffered
        let (prev2, rev2) = engine.set_capture_mode(QueryCaptureMode::Off, None);
        assert_eq!(prev2, QueryCaptureMode::SlowAndErrors);
        assert_eq!(rev2, None);
        let ev = base_event(1, None, "H_OFF", "SELECT * FROM items");
        engine.record_wire_event(ev);
        assert_eq!(engine.query_stream(&QueryFilter::default()).total_buffered, 0);
        assert_eq!(engine.diagnostics_summary(0).total_queries, 1);
    }

    #[test]
    fn test_query_stream_user_filter_and_distinct_users() {
        let engine = ObservabilityEngine::new(ObserveConfig::default());

        let mut q1 = base_event(1, None, "H_U1", "SELECT * FROM orders");
        q1.user = "app_rw".to_string();
        engine.record_wire_event(q1);

        let mut q2 = base_event(2, None, "H_U2", "SELECT * FROM reports");
        q2.user = "analytics_ro".to_string();
        engine.record_wire_event(q2);

        let all = engine.query_stream(&QueryFilter::default());
        assert_eq!(all.distinct_users, vec!["analytics_ro", "app_rw"]);
        assert_eq!(all.matched_count, 2);

        let filtered = engine.query_stream(&QueryFilter {
            user: Some("analytics_ro".to_string()),
            ..Default::default()
        });
        assert_eq!(filtered.matched_count, 1);
        assert_eq!(filtered.items[0].statement_hash, "H_U2");
    }

    #[test]
    fn test_trace_id_filter_and_correlation_overview() {
        let engine = ObservabilityEngine::new(ObserveConfig::default());
        engine.register_external_operation(
            "0195a0b1-c2d3-7e4f-8a9b-0c1d2e3f4a5b",
            "GetOrderDetails",
            "SpectraGQL",
            vec!["ord_991".to_string()],
        );

        let mut q1 = base_event(1, None, "H_C1", "SELECT * FROM orders WHERE id = $1");
        q1.param_oids = vec![25];
        q1.param_formats = vec![0];
        q1.raw_params = vec![Some(Bytes::from_static(b"ord_991"))];
        q1.duration_us = 1_500;
        engine.record_wire_event(q1);

        let mut q2 = base_event(
            2,
            None,
            "H_C2",
            "/* traceparent='trace-tag-42', operation='ListUsers' */ SELECT * FROM users",
        );
        q2.duration_us = 500;
        engine.record_wire_event(q2);

        let q3 = base_event(3, None, "H_UNCORR", "SELECT count(*) FROM metrics");
        engine.record_wire_event(q3);

        // Filter query_stream by trace_id
        let trace_page = engine.query_stream(&QueryFilter {
            trace_id: Some("0195a0b1-c2d3-7e4f-8a9b-0c1d2e3f4a5b".to_string()),
            ..Default::default()
        });
        assert_eq!(trace_page.matched_count, 1);
        assert_eq!(trace_page.items[0].statement_hash, "H_C1");

        // Correlation overview rolls up KPIs, methods, traces, and active operations
        let overview = engine.correlation_overview(Some("app_db"));
        assert_eq!(overview.database.as_deref(), Some("app_db"));
        assert_eq!(overview.total_buffered_queries, 3);
        assert_eq!(overview.correlated_queries, 2);
        assert_eq!(overview.by_method.causal_value_fingerprint, 1);
        assert_eq!(overview.by_method.sqlcommenter_tag, 1);
        assert_eq!(overview.active_operations_count, 1);
        assert_eq!(overview.traces.len(), 2);
        assert_eq!(overview.active_operations[0].matched_queries, 1);
        assert_eq!(overview.active_operations[0].scalar_preview, vec!["ord_991"]);

        // Privacy check: Redacted mode omits scalar_preview
        let _ = engine.set_param_capture_mode(ParamCaptureMode::Redacted, None);
        let redacted = engine.correlation_overview(Some("app_db"));
        assert!(redacted.active_operations[0].scalar_preview.is_empty());
        assert_eq!(redacted.active_operations[0].scalar_count, 1);
    }

    #[test]
    fn test_correlation_ttl_scoring_backfill_and_w3c_traceparent() {
        let mut cfg = ObserveConfig::default();
        cfg.correlation_ttl_ms = 5_000;
        let engine = ObservabilityEngine::new(cfg);

        // 1. TTL eviction: stale operation from t=1000 must not match query at t=10_000
        engine.register_external_operation_at(
            "0195a0b1-0000-7000-8000-000000000001",
            "StaleOp",
            "SpectraGQL",
            vec!["ord_stale_001".to_string()],
            1_000,
        );
        let mut q_stale = base_event(1, None, "H_STALE", "SELECT * FROM orders WHERE id = $1");
        q_stale.timestamp_ms = 10_000;
        q_stale.param_oids = vec![25];
        q_stale.param_formats = vec![0];
        q_stale.raw_params = vec![Some(Bytes::from_static(b"ord_stale_001"))];
        let rec_stale = engine.record_wire_event(q_stale);
        assert!(rec_stale.correlation.is_none());

        // 2. Multi-scalar scoring: op with 2 matching scalars beats newer op with only 1 matching scalar
        engine.register_external_operation_at(
            "0195a0b1-0000-7000-8000-000000000002",
            "SpecificOp",
            "SpectraGQL",
            vec!["user_shared_99".to_string(), "order_unique_77".to_string()],
            10_100,
        );
        engine.register_external_operation_at(
            "0195a0b1-0000-7000-8000-000000000003",
            "BroaderNewerOp",
            "SpectraGQL",
            vec!["user_shared_99".to_string()],
            10_200,
        );
        let mut q_multi = base_event(
            2,
            None,
            "H_MULTI",
            "SELECT * FROM orders WHERE user_id = $1 AND id = $2",
        );
        q_multi.timestamp_ms = 10_300;
        q_multi.param_oids = vec![25, 25];
        q_multi.param_formats = vec![0, 0];
        q_multi.raw_params = vec![
            Some(Bytes::from_static(b"user_shared_99")),
            Some(Bytes::from_static(b"order_unique_77")),
        ];
        let rec_multi = engine.record_wire_event(q_multi);
        assert_eq!(
            rec_multi.correlation.as_ref().map(|c| c.operation_name.as_str()),
            Some("SpecificOp")
        );

        // 3. Retroactive backfill: query finishes 500ms before async registration lands
        let mut q_race = base_event(3, None, "H_RACE", "SELECT * FROM items WHERE slug = $1");
        q_race.timestamp_ms = 11_000;
        q_race.param_oids = vec![25];
        q_race.param_formats = vec![0];
        q_race.raw_params = vec![Some(Bytes::from_static(b"slug-race-9988"))];
        let rec_race = engine.record_wire_event(q_race);
        assert!(rec_race.correlation.is_none());

        engine.register_external_operation_at(
            "0195a0b1-0000-7000-8000-000000000004",
            "RaceOp",
            "SpectraGQL",
            vec!["slug-race-9988".to_string()],
            11_500,
        );
        let backfilled = engine.query_stream(&QueryFilter {
            trace_id: Some("0195a0b1-0000-7000-8000-000000000004".to_string()),
            ..Default::default()
        });
        assert_eq!(backfilled.matched_count, 1);
        assert_eq!(backfilled.items[0].statement_hash, "H_RACE");

        // 4. W3C traceparent via SET LOCAL canonicalizes to hyphenated UUIDv7
        let mut q_tp = base_event(4, Some(9), "H_TP", "SELECT * FROM widgets LIMIT 20");
        q_tp.timestamp_ms = 12_000;
        q_tp.session_tags.insert(
            "request.spectra.trace_id".to_string(),
            "00-0195a0b1c2d37e4f8a9b0c1d2e3f4a5b-8a9b0c1d2e3f4a5b-01".to_string(),
        );
        let rec_tp = engine.record_wire_event(q_tp);
        assert_eq!(
            rec_tp.correlation.as_ref().map(|c| c.trace_id.as_str()),
            Some("0195a0b1-c2d3-7e4f-8a9b-0c1d2e3f4a5b")
        );
        assert_eq!(
            rec_tp.correlation.as_ref().map(|c| c.match_method.as_str()),
            Some("set_local_tag")
        );
        let tp_page = engine.query_stream(&QueryFilter {
            trace_id: Some("0195a0b1-c2d3-7e4f-8a9b-0c1d2e3f4a5b".to_string()),
            ..Default::default()
        });
        assert_eq!(tp_page.matched_count, 1);
        assert_eq!(tp_page.items[0].statement_hash, "H_TP");
    }

    #[test]
    fn test_leading_sqlcommenter_still_triggers_n1_shadow_explain_ignore_and_enriches_context() {
        let mut cfg = ObserveConfig::default();
        cfg.n_plus_one_threshold = 3;
        cfg.slow_query_ms = 50;
        let engine = ObservabilityEngine::new(cfg);

        // 1. Leading-commented `SELECT 1` is still ignored by ignore_sql_prefixes
        let q_ping = base_event(
            1,
            None,
            "H_PING",
            "/* traceparent='00-0195a0b1c2d37e4f8a9b0c1d2e3f4a5b-8a9b0c1d2e3f4a5b-01' */ SELECT 1",
        );
        engine.record_wire_event(q_ping);
        assert_eq!(engine.diagnostics_summary(10).recent_queries.len(), 0);

        // 2. Leading-commented slow SELECTs still trigger N+1 burst detector + clean Shadow EXPLAIN
        //    and enrich operation_name (controller.action) + service (application)
        for i in 1..=3i64 {
            let mut q = base_event(
                2,
                Some(10),
                "H_N1_CMT",
                "/*application='storefront',controller='orders',action='show',traceparent='00-0195a0b1c2d37e4f8a9b0c1d2e3f4a5b-8a9b0c1d2e3f4a5b-01'*/ SELECT * FROM orders WHERE id = $1",
            );
            q.duration_us = 75_000; // 75ms >= 50ms slow_query_ms
            q.param_oids = vec![20];
            q.param_formats = vec![0];
            q.raw_params = vec![Some(Bytes::from(i.to_string()))];
            let rec = engine.record_wire_event(q);
            let corr = rec.correlation.expect("sqlcommenter correlation");
            assert_eq!(corr.trace_id, "0195a0b1-c2d3-7e4f-8a9b-0c1d2e3f4a5b");
            assert_eq!(corr.operation_name, "orders.show");
            assert_eq!(corr.service, "storefront");
        }

        let diag = engine.diagnostics_summary(10);
        assert_eq!(
            diag.n_plus_one_alerts.len(),
            1,
            "Leading SQLCommenter SELECT must still trigger N+1 detection"
        );
        assert!(
            !diag.shadow_explain_candidates.is_empty(),
            "Leading SQLCommenter slow SELECT must still generate Shadow EXPLAIN"
        );
        assert!(
            diag.shadow_explain_candidates[0]
                .explain_sql
                .starts_with("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT * FROM orders"),
            "Shadow EXPLAIN should strip leading trace comment: {}",
            diag.shadow_explain_candidates[0].explain_sql
        );
    }
}
