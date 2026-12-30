use anyhow::{Context, Result, anyhow};
use arc_swap::ArcSwap;
use bytes::{BufMut, Bytes, BytesMut};
use chrono::Utc;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use spectrapg_ha::{FailoverReason, HaCoordinator, HaState, HaWaitError};
use spectrapg_observe::{ObservabilityEngine, WireTapEvent};
use spectrapg_protocol::{
    BackendMessage, FieldDescription, FrontendMessage, PgWireError, ScramSha256Client,
    SessionCommand, StartupPacket, TxState, WireFrame, classify_sql_command,
    compute_pg_md5_password, compute_statement_hash, compute_statement_hash_scoped,
    decode_bind_params, encode_auth_ok, encode_backend_key_data, encode_close_complete,
    encode_close_frame, encode_command_complete, encode_describe_frame, encode_error_response,
    encode_parameter_status, encode_parse_complete, encode_parse_frame, encode_password_message,
    encode_ready_for_query, encode_simple_query_frame, encode_ssl_rejection, encode_sync_frame,
    encode_text_result_set, extract_set_config_local, normalize_sql, rewrite_bind_frame_stmt,
    strip_sql_block_comments,
};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, Semaphore};

/// Trait alias for any bidirectional async byte stream (e.g. `TcpStream`, TLS stream, or `DuplexStream`).
pub trait AsyncWireStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncWireStream for T {}

pub type BackendStreamFuture = Pin<Box<dyn std::future::Future<Output = Result<Box<dyn AsyncWireStream>>> + Send>>;
pub type BackendConnector = Arc<dyn Fn() -> BackendStreamFuture + Send + Sync>;
pub type RoutedBackendConnector = Arc<dyn Fn(String) -> BackendStreamFuture + Send + Sync>;

/// Pooling granularity mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PoolMode {
    Transaction,
    Session,
}

/// Configuration for the `SpectraPG` transaction pooler.
#[derive(Clone, Serialize, Deserialize)]
pub struct PoolConfig {
    pub upstream_addr: String,
    pub upstream_user: String,
    pub upstream_password: Option<String>,
    pub upstream_database: String,
    pub pool_size: usize,
    pub pool_mode: PoolMode,
    pub global_statement_cache: bool,
    pub max_cached_statements_per_backend: usize,
    pub admin_databases: Vec<String>,
    /// Optional allowlist of PGv3 startup `user` names authorized to connect to this database.
    /// Empty means any user is allowed.
    #[serde(default)]
    pub allowed_users: Vec<String>,
}

impl std::fmt::Debug for PoolConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PoolConfig")
            .field("upstream_addr", &self.upstream_addr)
            .field("upstream_user", &self.upstream_user)
            .field(
                "upstream_password",
                &self.upstream_password.as_ref().map(|_| "[REDACTED]"),
            )
            .field("upstream_database", &self.upstream_database)
            .field("pool_size", &self.pool_size)
            .field("pool_mode", &self.pool_mode)
            .field("global_statement_cache", &self.global_statement_cache)
            .field(
                "max_cached_statements_per_backend",
                &self.max_cached_statements_per_backend,
            )
            .field("admin_databases", &self.admin_databases)
            .field("allowed_users", &self.allowed_users)
            .finish()
    }
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            upstream_addr: "127.0.0.1:5432".to_string(),
            upstream_user: "postgres".to_string(),
            upstream_password: None,
            upstream_database: "postgres".to_string(),
            pool_size: 20,
            pool_mode: PoolMode::Transaction,
            global_statement_cache: true,
            max_cached_statements_per_backend: 512,
            admin_databases: vec!["spectrapg".to_string(), "pgbouncer".to_string()],
            allowed_users: Vec::new(),
        }
    }
}

impl PoolConfig {
    /// Parses a standard `postgresql://user:pass@host:port/dbname` connection URL into `PoolConfig`.
    pub fn from_postgres_url(url: &str, pool_size: usize) -> Result<Self> {
        let rest = url
            .strip_prefix("postgresql://")
            .or_else(|| url.strip_prefix("postgres://"))
            .ok_or_else(|| anyhow!("Database URL must start with postgresql:// or postgres://"))?;

        let (host_and_auth, db_and_query) = rest.split_once('/').unwrap_or((rest, "postgres"));
        let database = db_and_query
            .split('?')
            .next()
            .filter(|s| !s.is_empty())
            .unwrap_or("postgres")
            .to_string();

        let (user, password, host_port) = if let Some((auth, hp)) = host_and_auth.rsplit_once('@') {
            if let Some((u, p)) = auth.split_once(':') {
                (u.to_string(), Some(p.to_string()), hp)
            } else {
                (auth.to_string(), None, hp)
            }
        } else {
            ("postgres".to_string(), None, host_and_auth)
        };

        let upstream_addr = if host_port.contains(':') {
            host_port.to_string()
        } else {
            format!("{}:5432", host_port)
        };

        Ok(Self {
            upstream_addr,
            upstream_user: user,
            upstream_password: password,
            upstream_database: database,
            pool_size: pool_size.max(1),
            ..Default::default()
        })
    }
}

/// Globally cached prepared statement definition (`SPECTRA_<hash>`).
#[derive(Debug, Clone)]
pub struct CachedStatementDef {
    pub global_name: String,
    pub sql: String,
    pub param_oids: Vec<u32>,
    /// Cached raw `ParameterDescription ('t')` frame from Postgres if `Describe('S')` was run.
    pub param_desc_raw: Option<Bytes>,
    /// Cached raw `RowDescription ('T')` or `NoData ('n')` frame from Postgres if `Describe('S')` was run.
    pub row_desc_raw: Option<Bytes>,
    pub row_fields: Vec<FieldDescription>,
}

/// Physical PostgreSQL backend connection managed by `TransactionPool`.
pub struct BackendConn {
    pub id: u64,
    pub upstream_generation: u64,
    pub stream: Box<dyn AsyncWireStream>,
    pub read_buf: BytesMut,
    pub process_id: i32,
    pub secret_key: i32,
    pub server_params: HashMap<String, String>,
    pub prepared_statements: HashSet<String>,
    pub prepared_lru: VecDeque<String>,
    pub applied_session_vars: HashMap<String, String>,
    pub tx_state: TxState,
}

impl BackendConn {
    pub async fn connect(id: u64, cfg: &PoolConfig) -> Result<Self> {
        Self::connect_for_generation(id, cfg, 0).await
    }

    pub async fn connect_for_generation(
        id: u64,
        cfg: &PoolConfig,
        upstream_generation: u64,
    ) -> Result<Self> {
        let stream = TcpStream::connect(&cfg.upstream_addr)
            .await
            .with_context(|| format!("Failed to connect to upstream PG at {}", cfg.upstream_addr))?;
        let _ = stream.set_nodelay(true);
        Self::connect_with_stream_for_generation(id, Box::new(stream), cfg, upstream_generation)
            .await
    }

    pub async fn connect_with_stream(
        id: u64,
        stream: Box<dyn AsyncWireStream>,
        cfg: &PoolConfig,
    ) -> Result<Self> {
        Self::connect_with_stream_for_generation(id, stream, cfg, 0).await
    }

    pub async fn connect_with_stream_for_generation(
        id: u64,
        mut stream: Box<dyn AsyncWireStream>,
        cfg: &PoolConfig,
        upstream_generation: u64,
    ) -> Result<Self> {
        let startup = StartupPacket::encode_startup(&[
            ("user", &cfg.upstream_user),
            ("database", &cfg.upstream_database),
            ("application_name", "spectrapg-pool"),
            ("client_encoding", "UTF8"),
        ]);
        stream.write_all(&startup).await?;

        let mut read_buf = BytesMut::with_capacity(8192);
        let mut server_params = HashMap::new();
        let mut process_id = 0;
        let mut secret_key = 0;
        let mut scram_client: Option<ScramSha256Client> = None;
        let tx_state;

        loop {
            while let Some(frame) = WireFrame::try_read(&mut read_buf)? {
                match BackendMessage::parse(&frame)? {
                    BackendMessage::AuthenticationOk => {}
                    BackendMessage::AuthenticationCleartextPassword => {
                        let pwd = cfg.upstream_password.as_deref().unwrap_or("");
                        let pframe = encode_password_message(pwd);
                        stream.write_all(&pframe).await?;
                    }
                    BackendMessage::AuthenticationMd5Password { salt } => {
                        let pwd = cfg.upstream_password.as_deref().unwrap_or("");
                        let md5_resp = compute_pg_md5_password(&cfg.upstream_user, pwd, &salt);
                        let pframe = encode_password_message(&md5_resp);
                        stream.write_all(&pframe).await?;
                    }
                    BackendMessage::AuthenticationSasl { mechanisms } => {
                        if !mechanisms.iter().any(|m| m == "SCRAM-SHA-256") {
                            return Err(anyhow!(
                                "Upstream PostgreSQL requested unsupported SASL mechanisms: {:?}",
                                mechanisms
                            ));
                        }
                        let pwd = cfg.upstream_password.as_deref().unwrap_or("");
                        let scram = ScramSha256Client::new(pwd);
                        let init_frame = scram.encode_sasl_initial_response();
                        scram_client = Some(scram);
                        stream.write_all(&init_frame).await?;
                    }
                    BackendMessage::AuthenticationSaslContinue { data } => {
                        let scram = scram_client.as_mut().ok_or_else(|| {
                            anyhow!("Received unexpected AuthenticationSASLContinue")
                        })?;
                        let final_frame = scram.process_server_first(&data)?;
                        stream.write_all(&final_frame).await?;
                    }
                    BackendMessage::AuthenticationSaslFinal { data } => {
                        if let Some(ref scram) = scram_client {
                            scram.verify_server_final(&data)?;
                        }
                    }
                    BackendMessage::ParameterStatus { name, value } => {
                        server_params.insert(name, value);
                    }
                    BackendMessage::BackendKeyData {
                        process_id: pid,
                        secret_key: sk,
                    } => {
                        process_id = pid;
                        secret_key = sk;
                    }
                    BackendMessage::ReadyForQuery { state } => {
                        tx_state = state;
                        return Ok(Self {
                            id,
                            upstream_generation,
                            stream,
                            read_buf,
                            process_id,
                            secret_key,
                            server_params,
                            prepared_statements: HashSet::new(),
                            prepared_lru: VecDeque::new(),
                            applied_session_vars: HashMap::new(),
                            tx_state,
                        });
                    }
                    BackendMessage::ErrorResponse(err) => {
                        return Err(anyhow!(
                            "Upstream PostgreSQL authentication/startup error [{}]: {}",
                            err.code,
                            err.message
                        ));
                    }
                    _ => {}
                }
            }

            let n = stream.read_buf(&mut read_buf).await?;
            if n == 0 {
                return Err(anyhow!("Upstream PostgreSQL closed connection during startup"));
            }
        }
    }

    /// Reads backend frames until `ReadyForQuery ('Z')` is encountered, returning all frames in order.
    pub async fn read_until_ready(&mut self) -> Result<(Vec<WireFrame>, TxState)> {
        let mut frames = Vec::new();
        loop {
            while let Some(frame) = WireFrame::try_read(&mut self.read_buf)? {
                let maybe_ready = BackendMessage::fast_ready_for_query(&frame);
                frames.push(frame);
                if let Some(state) = maybe_ready {
                    self.tx_state = state;
                    return Ok((frames, state));
                }
            }
            let n = self.stream.read_buf(&mut self.read_buf).await?;
            if n == 0 {
                return Err(anyhow!(
                    "Upstream PostgreSQL connection #{} closed unexpectedly",
                    self.id
                ));
            }
        }
    }

    /// Ensures session-level `SET` variables match the client's virtual session map,
    /// resetting any leftover session variables from a previous client that are not in `desired`.
    pub async fn sync_session_vars(&mut self, desired: &HashMap<String, String>) -> Result<()> {
        let mut diff_sql = String::new();
        let stale_keys: Vec<String> = self
            .applied_session_vars
            .keys()
            .filter(|k| !desired.contains_key(*k))
            .cloned()
            .collect();
        for k in stale_keys {
            let safe_k = k.replace('"', "");
            diff_sql.push_str(&format!("RESET {};", safe_k));
            self.applied_session_vars.remove(&k);
        }
        for (k, v) in desired {
            if self.applied_session_vars.get(k) != Some(v) {
                diff_sql.push_str(&format_set_session_var_sql(k, v));
                self.applied_session_vars.insert(k.clone(), v.clone());
            }
        }
        if !diff_sql.is_empty() {
            let q = encode_simple_query_frame(&diff_sql);
            self.stream.write_all(&q).await?;
            let _ = self.read_until_ready().await?;
        }
        Ok(())
    }

    /// Performs a lightweight PGv3 wire health-check (`SimpleQuery("")` -> `EmptyQueryResponse` + `ReadyForQuery`).
    pub async fn ping(&mut self) -> Result<()> {
        let q = encode_simple_query_frame("");
        self.stream.write_all(&q).await?;
        let (_, state) = self.read_until_ready().await?;
        self.tx_state = state;
        Ok(())
    }

    /// Verifies that this backend connection is attached to a writable PostgreSQL Primary
    /// (`pg_is_in_recovery() == false` and `transaction_read_only != "on"`).
    pub async fn verify_writable_primary(&mut self) -> Result<bool> {
        let q = encode_simple_query_frame(
            "SELECT pg_is_in_recovery(), current_setting('transaction_read_only')",
        );
        self.stream.write_all(&q).await?;
        let (frames, state) = self.read_until_ready().await?;
        self.tx_state = state;
        for f in &frames {
            match BackendMessage::parse(f)? {
                BackendMessage::DataRow { columns } if columns.len() >= 2 => {
                    let in_rec = columns[0]
                        .as_deref()
                        .map(|b| String::from_utf8_lossy(b).trim().to_ascii_lowercase())
                        .unwrap_or_else(|| "t".to_string());
                    let tx_ro = columns[1]
                        .as_deref()
                        .map(|b| String::from_utf8_lossy(b).trim().to_ascii_lowercase())
                        .unwrap_or_else(|| "on".to_string());
                    let is_primary = matches!(in_rec.as_str(), "f" | "false" | "0");
                    let is_writable = tx_ro != "on" && tx_ro != "true";
                    return Ok(is_primary && is_writable);
                }
                BackendMessage::ErrorResponse(err) => {
                    return Err(anyhow!(
                        "Primary writability check failed [{}]: {}",
                        err.code,
                        err.message
                    ));
                }
                _ => {}
            }
        }
        Ok(false)
    }

    /// Registers a global statement name (`SPECTRA_<hash>`) on this backend connection.
    /// If the backend exceeds `max_cap`, evicts the oldest prepared statement and returns
    /// a `Close('S', evicted)` wire frame to pipeline ahead of the new `Parse`.
    pub fn record_prepared_statement(&mut self, global_name: String, max_cap: usize) -> Option<Bytes> {
        let cap = max_cap.max(1);
        let mut close_frame = None;
        if !self.prepared_statements.contains(&global_name) {
            if self.prepared_statements.len() >= cap {
                if let Some(evicted) = self.prepared_lru.pop_front() {
                    self.prepared_statements.remove(&evicted);
                    close_frame = Some(encode_close_frame(b'S', &evicted));
                }
            }
            self.prepared_statements.insert(global_name.clone());
            self.prepared_lru.push_back(global_name);
        }
        close_frame
    }
}

/// Live client session metadata for `SHOW CLIENTS` and `CancelRequest` routing.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientSessionInfo {
    pub client_id: u64,
    pub peer_addr: String,
    pub user: String,
    pub database: String,
    pub application_name: String,
    pub connected_at_ms: u64,
    pub process_id: i32,
    pub secret_key: i32,
    pub active_backend_id: Option<u64>,
    pub active_backend_key: Option<(i32, i32)>,
    pub tx_state: TxState,
}

/// Pool statistics snapshot for `SHOW POOLS`, `SHOW STATS`, and the `:6433` Admin API.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolMetricsSnapshot {
    pub database: String,
    pub user: String,
    pub pool_mode: String,
    pub max_pool_size: usize,
    pub active_clients: usize,
    pub waiting_clients: usize,
    pub active_backends: usize,
    pub idle_backends: usize,
    pub total_transactions: u64,
    pub total_queries: u64,
    pub total_statement_cache_hits: u64,
    pub global_cached_statements: usize,
    pub paused: bool,
}

/// Smart PGv3 Transaction Pooler and Global Prepared Statement Coordinator.
#[derive(Clone)]
pub struct TransactionPool {
    pub config: PoolConfig,
    pub observe: ObservabilityEngine,
    active_primary: Arc<ArcSwap<PoolConfig>>,
    ha: Option<Arc<HaCoordinator>>,
    semaphore: Arc<Semaphore>,
    idle_backends: Arc<Mutex<VecDeque<BackendConn>>>,
    next_backend_id: Arc<AtomicU64>,
    next_client_id: Arc<AtomicU64>,
    next_tx_id: Arc<AtomicU64>,
    active_backends: Arc<AtomicUsize>,
    waiting_clients: Arc<AtomicUsize>,
    total_transactions: Arc<AtomicU64>,
    total_queries: Arc<AtomicU64>,
    statement_cache_hits: Arc<AtomicU64>,
    paused: Arc<AtomicBool>,
    global_statements: Arc<RwLock<HashMap<String, CachedStatementDef>>>,
    clients: Arc<RwLock<HashMap<u64, ClientSessionInfo>>>,
    server_params_template: Arc<RwLock<HashMap<String, String>>>,
    custom_connector: Option<BackendConnector>,
    custom_routed_connector: Option<RoutedBackendConnector>,
}

/// Column metadata returned by `TransactionPool::execute_admin_sql`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdminColumnMeta {
    pub name: String,
    pub type_oid: u32,
    pub type_name: String,
}

/// Execution options for `TransactionPool::execute_admin_sql`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdminQueryOptions {
    pub read_only: bool,
    pub max_rows: usize,
    pub timeout_ms: u64,
}

impl Default for AdminQueryOptions {
    fn default() -> Self {
        Self {
            read_only: true,
            max_rows: 500,
            timeout_ms: 5_000,
        }
    }
}

/// Structured result set returned by `TransactionPool::execute_admin_sql`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdminQueryResult {
    pub columns: Vec<AdminColumnMeta>,
    pub rows: Vec<Vec<Option<String>>>,
    pub row_count: usize,
    pub total_rows_seen: usize,
    pub truncated: bool,
    pub command_tag: Option<String>,
    pub duration_us: u64,
    pub read_only: bool,
    pub error: Option<PgWireError>,
}

fn pg_type_name(oid: u32) -> &'static str {
    match oid {
        16 => "bool",
        17 => "bytea",
        18 => "char",
        19 => "name",
        20 => "int8",
        21 => "int2",
        23 => "int4",
        25 => "text",
        26 => "oid",
        114 => "json",
        700 => "float4",
        701 => "float8",
        1000 => "bool[]",
        1007 => "int4[]",
        1009 => "text[]",
        1016 => "int8[]",
        1042 => "bpchar",
        1043 => "varchar",
        1082 => "date",
        1083 => "time",
        1114 => "timestamp",
        1184 => "timestamptz",
        1186 => "interval",
        1700 => "numeric",
        2950 => "uuid",
        2951 => "uuid[]",
        3802 => "jsonb",
        3807 => "jsonb[]",
        _ => "unknown",
    }
}

impl TransactionPool {
    pub fn new(config: PoolConfig, observe: ObservabilityEngine) -> Self {
        let mut default_params = HashMap::new();
        default_params.insert("server_version".to_string(), "16.0 (SpectraPG)".to_string());
        default_params.insert("server_encoding".to_string(), "UTF8".to_string());
        default_params.insert("client_encoding".to_string(), "UTF8".to_string());
        default_params.insert("DateStyle".to_string(), "ISO, MDY".to_string());
        default_params.insert("TimeZone".to_string(), "UTC".to_string());
        default_params.insert("integer_datetimes".to_string(), "on".to_string());
        default_params.insert("standard_conforming_strings".to_string(), "on".to_string());

        let active_primary = Arc::new(ArcSwap::from_pointee(config.clone()));
        Self {
            active_primary,
            ha: None,
            semaphore: Arc::new(Semaphore::new(config.pool_size.max(1))),
            idle_backends: Arc::new(Mutex::new(VecDeque::new())),
            next_backend_id: Arc::new(AtomicU64::new(1)),
            next_client_id: Arc::new(AtomicU64::new(1)),
            next_tx_id: Arc::new(AtomicU64::new(1)),
            active_backends: Arc::new(AtomicUsize::new(0)),
            waiting_clients: Arc::new(AtomicUsize::new(0)),
            total_transactions: Arc::new(AtomicU64::new(0)),
            total_queries: Arc::new(AtomicU64::new(0)),
            statement_cache_hits: Arc::new(AtomicU64::new(0)),
            paused: Arc::new(AtomicBool::new(false)),
            global_statements: Arc::new(RwLock::new(HashMap::new())),
            clients: Arc::new(RwLock::new(HashMap::new())),
            server_params_template: Arc::new(RwLock::new(default_params)),
            custom_connector: None,
            custom_routed_connector: None,
            config,
            observe,
        }
    }

    pub fn with_custom_connector(mut self, connector: BackendConnector) -> Self {
        self.custom_connector = Some(connector);
        self
    }

    /// Injects an upstream-address-routed custom connector (for deterministic multi-node HA chaos testing).
    pub fn with_custom_routed_connector(mut self, connector: RoutedBackendConnector) -> Self {
        self.custom_routed_connector = Some(connector);
        self
    }

    /// Attaches a per-database isolated `HaCoordinator` to this pool, spawning a background task
    /// that evicts stale idle backends on switchover and pre-warms `min_idle` connections on the
    /// newly promoted Primary.
    pub fn with_ha_coordinator(mut self, ha: Arc<HaCoordinator>, min_idle: usize) -> Self {
        self.ha = Some(ha.clone());
        let pool_clone = self.clone();
        let target_min_idle = min_idle.min(self.config.pool_size);
        tokio::spawn(async move {
            let mut rx = ha.subscribe_state();
            loop {
                let state = rx.borrow_and_update().clone();
                match state {
                    HaState::Switching { generation, .. }
                    | HaState::DegradedNoPrimary { generation, .. } => {
                        pool_clone.evict_stale_idle_backends(generation).await;
                    }
                    HaState::Healthy { generation, .. } => {
                        let active = ha.active_primary();
                        if let Ok(next_cfg) = pool_clone.build_primary_pool_config(&active.url) {
                            pool_clone.active_primary.store(Arc::new(next_cfg));
                        }
                        pool_clone.evict_stale_idle_backends(generation).await;
                        if target_min_idle > 0 {
                            pool_clone.prewarm_idle_backends(target_min_idle, generation).await;
                        }
                    }
                }
                if rx.changed().await.is_err() {
                    break;
                }
            }
        });
        self
    }

    pub fn ha_coordinator(&self) -> Option<Arc<HaCoordinator>> {
        self.ha.clone()
    }

    pub fn active_upstream_addr(&self) -> String {
        self.active_primary.load().upstream_addr.clone()
    }

    fn build_primary_pool_config(&self, url: &str) -> Result<PoolConfig> {
        let mut next = PoolConfig::from_postgres_url(url, self.config.pool_size)?;
        next.pool_mode = self.config.pool_mode;
        next.global_statement_cache = self.config.global_statement_cache;
        next.max_cached_statements_per_backend = self.config.max_cached_statements_per_backend;
        next.admin_databases = self.config.admin_databases.clone();
        next.allowed_users = self.config.allowed_users.clone();
        Ok(next)
    }

    /// Immediately evicts and drops all idle backend connections from generations older than `min_generation`.
    pub async fn evict_stale_idle_backends(&self, min_generation: u64) {
        let mut idle = self.idle_backends.lock().await;
        idle.retain(|conn| conn.upstream_generation >= min_generation);
    }

    async fn prewarm_idle_backends(&self, target_min_idle: usize, generation: u64) {
        let existing_idle = { self.idle_backends.lock().await.len() };
        if existing_idle >= target_min_idle {
            return;
        }
        let needed = target_min_idle.saturating_sub(existing_idle);
        let cfg = self.active_primary.load_full();
        for _ in 0..needed {
            let Ok(permit) = self.semaphore.clone().try_acquire_owned() else {
                break;
            };
            let backend_id = self.next_backend_id.fetch_add(1, Ordering::Relaxed);
            match self.open_backend_connection(backend_id, &cfg, generation).await {
                Ok(mut conn) => {
                    if self.ha.is_some() {
                        match conn.verify_writable_primary().await {
                            Ok(true) => {}
                            _ => {
                                drop(permit);
                                break;
                            }
                        }
                    }
                    let mut idle = self.idle_backends.lock().await;
                    if self
                        .ha
                        .as_ref()
                        .map(|h| conn.upstream_generation >= h.current_generation())
                        .unwrap_or(true)
                    {
                        idle.push_back(conn);
                    }
                    drop(permit);
                }
                Err(_) => {
                    drop(permit);
                    break;
                }
            }
        }
    }

    async fn open_backend_connection(
        &self,
        backend_id: u64,
        cfg: &PoolConfig,
        generation: u64,
    ) -> Result<BackendConn> {
        if let Some(ref routed) = self.custom_routed_connector {
            let stream = (routed)(cfg.upstream_addr.clone()).await?;
            BackendConn::connect_with_stream_for_generation(backend_id, stream, cfg, generation)
                .await
        } else if let Some(ref connector) = self.custom_connector {
            let stream = (connector)().await?;
            BackendConn::connect_with_stream_for_generation(backend_id, stream, cfg, generation)
                .await
        } else {
            BackendConn::connect_for_generation(backend_id, cfg, generation).await
        }
    }

    /// Injects a shared client ID counter so virtual PIDs never collide across pools in a `PoolRouter`.
    pub fn with_shared_client_id_counter(mut self, counter: Arc<AtomicU64>) -> Self {
        self.next_client_id = counter;
        self
    }

    pub fn set_paused(&self, paused: bool) {
        self.paused.store(paused, Ordering::Relaxed);
    }

    pub fn client_sessions(&self) -> Vec<ClientSessionInfo> {
        self.clients.read().values().cloned().collect()
    }

    pub fn metrics_snapshot(&self) -> PoolMetricsSnapshot {
        let idle_len = self
            .idle_backends
            .try_lock()
            .map(|q| q.len())
            .unwrap_or(0);
        PoolMetricsSnapshot {
            database: self.config.upstream_database.clone(),
            user: self.config.upstream_user.clone(),
            pool_mode: match self.config.pool_mode {
                PoolMode::Transaction => "transaction".to_string(),
                PoolMode::Session => "session".to_string(),
            },
            max_pool_size: self.config.pool_size,
            active_clients: self.clients.read().len(),
            waiting_clients: self.waiting_clients.load(Ordering::Relaxed),
            active_backends: self.active_backends.load(Ordering::Relaxed),
            idle_backends: idle_len,
            total_transactions: self.total_transactions.load(Ordering::Relaxed),
            total_queries: self.total_queries.load(Ordering::Relaxed),
            total_statement_cache_hits: self.statement_cache_hits.load(Ordering::Relaxed),
            global_cached_statements: self.global_statements.read().len(),
            paused: self.paused.load(Ordering::Relaxed),
        }
    }

    /// Checks out a physical PostgreSQL backend connection for the duration of a transaction or batch.
    ///
    /// When an `HaCoordinator` is attached, holds incoming transactions across switchovers up to
    /// `failover_hold_timeout_ms`, evicts stale old-primary connections, and double-verifies
    /// `pg_is_in_recovery() == false` on freshly opened backend connections.
    pub async fn checkout_backend(&self) -> Result<(BackendConn, tokio::sync::OwnedSemaphorePermit)> {
        let ha_deadline = self.ha.as_ref().map(|h| {
            Instant::now() + Duration::from_millis(h.config().failover_hold_timeout_ms)
        });

        loop {
            let target_gen = if let Some(ref ha) = self.ha {
                let (active, generation) = ha.wait_for_healthy_primary().await?;
                let cur_cfg = self.active_primary.load();
                if cur_cfg.upstream_addr != active.host_port {
                    if let Ok(next_cfg) = self.build_primary_pool_config(&active.url) {
                        self.active_primary.store(Arc::new(next_cfg));
                    }
                }
                generation
            } else {
                0
            };

            self.waiting_clients.fetch_add(1, Ordering::Relaxed);
            let permit = self
                .semaphore
                .clone()
                .acquire_owned()
                .await
                .context("Transaction pool semaphore closed")?;
            self.waiting_clients.fetch_sub(1, Ordering::Relaxed);
            self.active_backends.fetch_add(1, Ordering::Relaxed);

            let maybe_conn = {
                let mut idle = self.idle_backends.lock().await;
                let mut found = None;
                while let Some(conn) = idle.pop_front() {
                    if conn.upstream_generation >= target_gen {
                        found = Some(conn);
                        break;
                    }
                    // Stale connection from a prior primary generation: drop immediately.
                }
                found
            };

            if let Some(conn) = maybe_conn {
                return Ok((conn, permit));
            }

            let target_cfg = self.active_primary.load_full();
            let backend_id = self.next_backend_id.fetch_add(1, Ordering::Relaxed);
            let conn_res = self
                .open_backend_connection(backend_id, &target_cfg, target_gen)
                .await;

            match conn_res {
                Ok(mut conn) => {
                    if let Some(ref ha) = self.ha {
                        match conn.verify_writable_primary().await {
                            Ok(true) => {}
                            Ok(false) => {
                                self.active_backends.fetch_sub(1, Ordering::Relaxed);
                                drop(conn);
                                drop(permit);
                                ha.trigger_reactive_failover(FailoverReason::SqlState25006);
                                if ha_deadline.map(|d| Instant::now() < d).unwrap_or(false) {
                                    tokio::time::sleep(Duration::from_millis(25)).await;
                                    continue;
                                }
                                return Err(anyhow::Error::new(HaWaitError::FailoverTimeout {
                                    timeout_ms: ha.config().failover_hold_timeout_ms,
                                }));
                            }
                            Err(e) => {
                                self.active_backends.fetch_sub(1, Ordering::Relaxed);
                                drop(conn);
                                drop(permit);
                                ha.trigger_reactive_failover(FailoverReason::TcpError);
                                if ha_deadline.map(|d| Instant::now() < d).unwrap_or(false) {
                                    tokio::time::sleep(Duration::from_millis(25)).await;
                                    continue;
                                }
                                return Err(e);
                            }
                        }
                    }
                    if !conn.server_params.is_empty() {
                        let mut tpl = self.server_params_template.write();
                        for (k, v) in &conn.server_params {
                            tpl.insert(k.clone(), v.clone());
                        }
                    }
                    return Ok((conn, permit));
                }
                Err(e) => {
                    self.active_backends.fetch_sub(1, Ordering::Relaxed);
                    drop(permit);
                    if let Some(ref ha) = self.ha {
                        ha.trigger_reactive_failover(FailoverReason::TcpError);
                        if ha_deadline.map(|d| Instant::now() < d).unwrap_or(false) {
                            tokio::time::sleep(Duration::from_millis(25)).await;
                            continue;
                        }
                    }
                    return Err(e);
                }
            }
        }
    }

    /// Discards a broken or stale backend connection without returning it to `idle_backends`.
    pub fn discard_backend(&self, conn: BackendConn, permit: tokio::sync::OwnedSemaphorePermit) {
        drop(conn);
        self.active_backends.fetch_sub(1, Ordering::Relaxed);
        drop(permit);
    }

    /// Inspects a PostgreSQL `ErrorResponse` for primary-demotion SQLSTATEs (`25006` / `57P01`)
    /// and triggers reactive HA failover immediately when detected. Returns `true` if the backend
    /// connection should be discarded rather than recycled.
    fn inspect_backend_error_for_ha(&self, err: &PgWireError) -> bool {
        let reason = match err.code.as_str() {
            "25006" => Some(FailoverReason::SqlState25006),
            "57P01" => Some(FailoverReason::SqlState57P01),
            _ => None,
        };
        if let Some(r) = reason {
            if let Some(ref ha) = self.ha {
                ha.trigger_reactive_failover(r);
            }
            return true;
        }
        false
    }

    /// Returns a backend connection to the idle queue if it is in `TxState::Idle` and matches
    /// the current HA upstream generation, or rolls it back / discards it otherwise.
    pub async fn checkin_backend(
        &self,
        mut conn: BackendConn,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) {
        if let Some(ref ha) = self.ha {
            if conn.upstream_generation < ha.current_generation()
                || !matches!(ha.current_state(), HaState::Healthy { .. })
            {
                self.discard_backend(conn, permit);
                return;
            }
        }

        if conn.tx_state != TxState::Idle {
            // Issue automatic ROLLBACK to clean up open transaction state before recycling
            let rb = encode_simple_query_frame("ROLLBACK");
            if conn.stream.write_all(&rb).await.is_ok() {
                if let Ok((_, state)) = conn.read_until_ready().await {
                    conn.tx_state = state;
                }
            }
        }

        if conn.tx_state == TxState::Idle {
            let mut idle = self.idle_backends.lock().await;
            let still_current = self
                .ha
                .as_ref()
                .map(|h| conn.upstream_generation >= h.current_generation())
                .unwrap_or(true);
            if still_current {
                idle.push_back(conn);
            }
        }
        self.active_backends.fetch_sub(1, Ordering::Relaxed);
        drop(permit);
    }

    /// Executes a simple SQL query (such as a compiled PostgREST JSON query) directly against the transaction pool
    /// without a localhost network hop, returning all `DataRow` text cells.
    pub async fn execute_direct_sql(
        &self,
        local_settings: &[(&str, &str)],
        sql: &str,
    ) -> Result<Vec<Vec<Option<String>>>> {
        let (mut backend, permit) = self.checkout_backend().await?;
        let start = Instant::now();

        let full_sql = if local_settings.is_empty() {
            sql.to_string()
        } else {
            let mut batch = String::from("BEGIN;");
            for (k, v) in local_settings {
                let safe_k = k.replace('"', "");
                let safe_v = v.replace('\'', "''");
                batch.push_str(&format!("SET LOCAL {} = '{}';", safe_k, safe_v));
            }
            batch.push_str(sql);
            if !sql.trim_end().ends_with(';') {
                batch.push(';');
            }
            batch.push_str("COMMIT;");
            batch
        };

        let frame_bytes = encode_simple_query_frame(&full_sql);
        let write_res = backend.stream.write_all(&frame_bytes).await;
        if let Err(e) = write_res {
            if let Some(ref ha) = self.ha {
                ha.trigger_reactive_failover(FailoverReason::TcpError);
            }
            self.discard_backend(backend, permit);
            return Err(e.into());
        }

        let (frames, _state) = match backend.read_until_ready().await {
            Ok(res) => res,
            Err(e) => {
                if let Some(ref ha) = self.ha {
                    ha.trigger_reactive_failover(FailoverReason::TcpError);
                }
                self.discard_backend(backend, permit);
                return Err(e);
            }
        };

        let duration_us = start.elapsed().as_micros() as u64;
        let mut rows_out = Vec::new();
        let mut wire_bytes = 0usize;
        let mut maybe_err: Option<PgWireError> = None;

        for f in &frames {
            wire_bytes += f.raw.len();
            match BackendMessage::parse(f)? {
                BackendMessage::DataRow { columns } => {
                    let mut row_vals = Vec::with_capacity(columns.len());
                    for col in columns {
                        match col {
                            None => row_vals.push(None),
                            Some(b) => {
                                row_vals.push(Some(String::from_utf8_lossy(&b).to_string()));
                            }
                        }
                    }
                    rows_out.push(row_vals);
                }
                BackendMessage::ErrorResponse(err) => {
                    maybe_err = Some(err);
                }
                _ => {}
            }
        }

        self.total_queries.fetch_add(1, Ordering::Relaxed);
        let stmt_hash = compute_statement_hash(sql, &[]);
        let mut local_tags = HashMap::new();
        for (k, v) in local_settings {
            local_tags.insert((*k).to_string(), (*v).to_string());
        }
        self.observe.tap_wire_event(WireTapEvent {
            client_id: 0,
            peer_addr: "internal:rest".to_string(),
            application_name: "spectrapg-rest".to_string(),
            database: self.config.upstream_database.clone(),
            user: self.config.upstream_user.clone(),
            tx_id: None,
            statement_hash: stmt_hash,
            sql: sql.to_string(),
            param_oids: vec![],
            param_formats: vec![],
            raw_params: vec![],
            row_fields: vec![],
            sample_first_row: vec![],
            column_byte_totals: vec![],
            rows_returned: rows_out.len() as u64,
            wire_bytes,
            duration_us,
            idle_before_query_ms: None,
            cache_hit: false,
            error: maybe_err.clone(),
            timestamp_ms: Utc::now().timestamp_millis().max(0) as u64,
            session_tags: local_tags,
        });

        let should_discard = maybe_err
            .as_ref()
            .map(|e| self.inspect_backend_error_for_ha(e))
            .unwrap_or(false);
        if should_discard {
            self.discard_backend(backend, permit);
        } else {
            self.checkin_backend(backend, permit).await;
        }

        if let Some(err) = maybe_err {
            return Err(anyhow!("PostgreSQL error [{}]: {}", err.code, err.message));
        }
        Ok(rows_out)
    }

    /// Executes an administrative SQL query directly against the transaction pool with column metadata,
    /// strict `READ ONLY` transaction enforcement by default, statement timeout, and row capping.
    ///
    /// Guarantees that any aborted/open backend transaction is rolled back (or the backend dropped)
    /// before returning the connection to the idle pool.
    pub async fn execute_admin_sql(
        &self,
        sql: &str,
        opts: AdminQueryOptions,
    ) -> Result<AdminQueryResult> {
        let trimmed = sql.trim();
        if trimmed.is_empty() {
            return Err(anyhow!("SQL query must not be empty"));
        }
        let max_rows = opts.max_rows.clamp(1, 5_000);
        let timeout_ms = opts.timeout_ms.clamp(100, 30_000);

        let (mut backend, permit) = self.checkout_backend().await?;
        let start = Instant::now();

        let mut batch = String::with_capacity(trimmed.len() + 128);
        if opts.read_only {
            batch.push_str("BEGIN TRANSACTION READ ONLY;");
        } else {
            batch.push_str("BEGIN;");
        }
        batch.push_str(&format!("SET LOCAL statement_timeout = '{}ms';", timeout_ms));
        batch.push_str(trimmed);
        if !trimmed.ends_with(';') {
            batch.push(';');
        }
        if opts.read_only {
            batch.push_str("ROLLBACK;");
        } else {
            batch.push_str("COMMIT;");
        }

        let frame_bytes = encode_simple_query_frame(&batch);
        if let Err(e) = backend.stream.write_all(&frame_bytes).await {
            self.active_backends.fetch_sub(1, Ordering::Relaxed);
            drop(permit);
            return Err(e.into());
        }

        let (frames, tx_state) = match backend.read_until_ready().await {
            Ok(res) => res,
            Err(e) => {
                self.active_backends.fetch_sub(1, Ordering::Relaxed);
                drop(permit);
                return Err(e);
            }
        };

        let duration_us = start.elapsed().as_micros() as u64;

        // If the backend ended in an open or failed transaction (e.g., error mid-batch),
        // roll it back cleanly before returning it to the idle pool; if rollback fails, drop it.
        let mut backend_clean = tx_state == TxState::Idle;
        if !backend_clean {
            let rb = encode_simple_query_frame("ROLLBACK;");
            if backend.stream.write_all(&rb).await.is_ok() {
                if let Ok((_, after_rb)) = backend.read_until_ready().await {
                    backend_clean = after_rb == TxState::Idle;
                }
            }
        }

        if backend_clean {
            self.checkin_backend(backend, permit).await;
        } else {
            self.active_backends.fetch_sub(1, Ordering::Relaxed);
            drop(permit);
        }

        let mut columns: Vec<AdminColumnMeta> = Vec::new();
        let mut rows: Vec<Vec<Option<String>>> = Vec::new();
        let mut total_rows_seen = 0usize;
        let mut truncated = false;
        let mut command_tag: Option<String> = None;
        let mut maybe_err: Option<PgWireError> = None;

        for f in &frames {
            match BackendMessage::parse(f)? {
                BackendMessage::RowDescription { fields } => {
                    columns = fields
                        .into_iter()
                        .map(|fd| AdminColumnMeta {
                            name: fd.name,
                            type_oid: fd.type_oid,
                            type_name: pg_type_name(fd.type_oid).to_string(),
                        })
                        .collect();
                    // Reset rows if multiple statements returned result sets; keep last result set
                    rows.clear();
                    total_rows_seen = 0;
                    truncated = false;
                }
                BackendMessage::DataRow { columns: row_cols } => {
                    total_rows_seen += 1;
                    if rows.len() < max_rows {
                        let mut row_vals = Vec::with_capacity(row_cols.len());
                        for col in row_cols {
                            match col {
                                None => row_vals.push(None),
                                Some(b) => {
                                    row_vals.push(Some(String::from_utf8_lossy(&b).to_string()));
                                }
                            }
                        }
                        rows.push(row_vals);
                    } else {
                        truncated = true;
                    }
                }
                BackendMessage::CommandComplete { tag, .. } => {
                    if !matches!(tag.as_str(), "BEGIN" | "SET" | "ROLLBACK" | "COMMIT") {
                        command_tag = Some(tag);
                    }
                }
                BackendMessage::ErrorResponse(err) => {
                    if maybe_err.is_none() {
                        maybe_err = Some(err);
                    }
                }
                _ => {}
            }
        }

        let row_count = rows.len();
        Ok(AdminQueryResult {
            columns,
            rows,
            row_count,
            total_rows_seen,
            truncated,
            command_tag,
            duration_us,
            read_only: opts.read_only,
            error: maybe_err,
        })
    }

    /// Handles a single PGv3 client connection from startup handshake through transaction-pooled multiplexing.
    pub async fn handle_client_stream<S: AsyncWireStream>(
        &self,
        mut client_stream: S,
        peer_addr: String,
    ) -> Result<()> {
        let mut client_buf = BytesMut::with_capacity(8192);

        // 1. Read StartupPacket (handling SSLRequest 'N' negotiation first if sent)
        let startup_params = 'startup: loop {
            while let Some(pkt) = StartupPacket::try_read(&mut client_buf)? {
                match pkt {
                    StartupPacket::SslRequest | StartupPacket::GssEncRequest => {
                        client_stream.write_all(&encode_ssl_rejection()).await?;
                    }
                    StartupPacket::CancelRequest {
                        process_id,
                        secret_key,
                    } => {
                        self.route_cancel_request(process_id, secret_key).await;
                        return Ok(());
                    }
                    StartupPacket::StartupMessage { params, .. } => {
                        break 'startup params;
                    }
                }
            }
            let n = client_stream.read_buf(&mut client_buf).await?;
            if n == 0 {
                return Ok(());
            }
        };

        self.handle_startup_session(client_stream, client_buf, peer_addr, startup_params)
            .await
    }

    /// Continues a PGv3 client session after `StartupPacket` has already been parsed and routed.
    pub async fn handle_startup_session<S: AsyncWireStream>(
        &self,
        mut client_stream: S,
        mut client_buf: BytesMut,
        peer_addr: String,
        startup_params: HashMap<String, String>,
    ) -> Result<()> {
        let client_id = self.next_client_id.fetch_add(1, Ordering::Relaxed);
        let user = startup_params
            .get("user")
            .cloned()
            .unwrap_or_else(|| "postgres".to_string());
        let database = startup_params
            .get("database")
            .cloned()
            .unwrap_or_else(|| user.clone());
        let mut application_name = startup_params
            .get("application_name")
            .cloned()
            .unwrap_or_else(|| "standalone-client".to_string());

        let is_admin_db = self
            .config
            .admin_databases
            .iter()
            .any(|d| d.eq_ignore_ascii_case(&database));

        // Enforce per-database `allowed_users` allowlist when configured
        if !is_admin_db
            && !self.config.allowed_users.is_empty()
            && !self.config.allowed_users.iter().any(|u| u == &user)
        {
            let err = encode_error_response(
                "FATAL",
                "28000",
                &format!(
                    "user \"{}\" is not authorized to access database \"{}\"",
                    user, database
                ),
            );
            let _ = client_stream.write_all(&err).await;
            return Ok(());
        }

        let v_pid = (10_000 + (client_id as i32) % 80_000).abs();
        let v_secret = generate_cancel_secret_key();

        // 2. Send pool-terminated AuthenticationOk + ParameterStatus + BackendKeyData + ReadyForQuery('I')
        let mut handshake = BytesMut::with_capacity(512);
        handshake.put_slice(&encode_auth_ok());
        {
            let tpl = self.server_params_template.read();
            for (k, v) in tpl.iter() {
                handshake.put_slice(&encode_parameter_status(k, v));
            }
        }
        handshake.put_slice(&encode_parameter_status(
            "application_name",
            &application_name,
        ));
        handshake.put_slice(&encode_backend_key_data(v_pid, v_secret));
        handshake.put_slice(&encode_ready_for_query(TxState::Idle));
        client_stream.write_all(&handshake).await?;

        self.clients.write().insert(
            client_id,
            ClientSessionInfo {
                client_id,
                peer_addr: peer_addr.clone(),
                user: user.clone(),
                database: database.clone(),
                application_name: application_name.clone(),
                connected_at_ms: Utc::now().timestamp_millis().max(0) as u64,
                process_id: v_pid,
                secret_key: v_secret,
                active_backend_id: None,
                active_backend_key: None,
                tx_state: TxState::Idle,
            },
        );

        let mut initial_session_vars = HashMap::new();
        if let Some(opts) = startup_params.get("options") {
            for (k, v) in parse_startup_options(opts) {
                if k == "application_name" && !startup_params.contains_key("application_name") {
                    application_name = v.clone();
                } else {
                    initial_session_vars.insert(k, v);
                }
            }
        }
        if let Some(sp) = startup_params.get("search_path") {
            initial_session_vars.insert("search_path".to_string(), sp.clone());
        }

        let res = self
            .client_loop(
                client_id,
                &mut client_stream,
                &mut client_buf,
                &peer_addr,
                &user,
                &database,
                &mut application_name,
                is_admin_db,
                initial_session_vars,
            )
            .await;

        self.clients.write().remove(&client_id);
        res
    }

    fn update_client_backend_state(
        &self,
        client_id: u64,
        backend: Option<&BackendConn>,
        tx_state: TxState,
    ) {
        if let Some(ci) = self.clients.write().get_mut(&client_id) {
            ci.active_backend_id = backend.map(|b| b.id);
            ci.active_backend_key = backend.map(|b| (b.process_id, b.secret_key));
            ci.tx_state = tx_state;
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn client_loop<S: AsyncWireStream>(
        &self,
        client_id: u64,
        client_stream: &mut S,
        client_buf: &mut BytesMut,
        peer_addr: &str,
        user: &str,
        database: &str,
        application_name: &mut String,
        is_admin_db: bool,
        initial_session_vars: HashMap<String, String>,
    ) -> Result<()> {
        // Client-local virtual prepared statement table: `client_stmt_name -> global_name (SPECTRA_*)`
        let mut client_stmts: HashMap<String, CachedStatementDef> = HashMap::new();
        // Client-local virtual portals: `portal_name -> (CachedStatementDef, param_formats, raw_params)`
        let mut client_portals: HashMap<
            String,
            (CachedStatementDef, Vec<i16>, Vec<Option<Bytes>>),
        > = HashMap::new();
        // Session-level SET variables tracked across transaction checkouts (seeded from PGv3 startup options)
        let mut session_vars: HashMap<String, String> = initial_session_vars;
        // Transaction-scoped SET LOCAL variables (cleared automatically when transaction returns to Idle)
        let mut tx_local_tags: HashMap<String, String> = HashMap::new();

        // Currently pinned backend connection (when in an active transaction or batch)
        let mut pinned_backend: Option<(BackendConn, tokio::sync::OwnedSemaphorePermit)> = None;
        let mut current_tx_id: Option<u64> = None;
        let mut last_ready_in_tx_instant: Option<Instant> = None;

        // Outbound batch buffer of frames to send to the backend on `Sync ('S')` or `Flush ('H')` or `SimpleQuery ('Q')`
        let mut pending_backend_bytes = BytesMut::new();
        // Number of synthetic `ParseComplete ('1')` frames we injected behind-the-scenes that must be stripped
        let mut injected_parse_completes: usize = 0;
        // Number of synthetic `CloseComplete ('3')` frames from LRU statement eviction that must be stripped
        let mut injected_close_completes: usize = 0;
        // Statement targeted by an in-flight `Describe('S', name)` frame
        let mut pending_describe_stmt: Option<String> = None;
        // Pending observability metadata for the active query in flight
        let mut pending_tap_meta: Option<(
            CachedStatementDef,
            Vec<i16>,
            Vec<Option<Bytes>>,
            bool,
        )> = None;

        loop {
            while let Some(frame) = WireFrame::try_read(client_buf)? {
                let msg = FrontendMessage::parse(&frame)?;
                match msg {
                    FrontendMessage::Terminate => {
                        if let Some((b, p)) = pinned_backend.take() {
                            self.checkin_backend(b, p).await;
                        }
                        return Ok(());
                    }

                    FrontendMessage::SimpleQuery { sql } => {
                        let cmd_class = classify_sql_command(&sql);

                        // 1. Handle PgBouncer / SpectraPG Admin Commands (`SHOW POOLS`, `SHOW STATS`, etc.)
                        if is_admin_db
                            || matches!(cmd_class, Some(SessionCommand::AdminCommand(_)))
                        {
                            let admin_cmd = match cmd_class {
                                Some(SessionCommand::AdminCommand(c)) => c,
                                _ => sql.trim().trim_end_matches(';').to_ascii_uppercase(),
                            };
                            let response_bytes = self.execute_admin_command(&admin_cmd);
                            client_stream.write_all(&response_bytes).await?;
                            continue;
                        }

                        // 2. Intercept session-level `SET` when idle (no backend checkout required!)
                        if pinned_backend.is_none() {
                            if let Some(SessionCommand::SetSession { key, value }) = &cmd_class {
                                if key.eq_ignore_ascii_case("application_name") {
                                    *application_name = value.clone();
                                    if let Some(ci) = self.clients.write().get_mut(&client_id) {
                                        ci.application_name = value.clone();
                                    }
                                }
                                session_vars.insert(key.to_ascii_lowercase(), value.clone());
                                let mut resp = BytesMut::new();
                                resp.put_slice(&encode_command_complete("SET"));
                                resp.put_slice(&encode_ready_for_query(TxState::Idle));
                                client_stream.write_all(&resp).await?;
                                continue;
                            }
                            if matches!(cmd_class, Some(SessionCommand::ResetAll)) {
                                session_vars.clear();
                                client_stmts.clear();
                                client_portals.clear();
                                let mut resp = BytesMut::new();
                                resp.put_slice(&encode_command_complete("DISCARD ALL"));
                                resp.put_slice(&encode_ready_for_query(TxState::Idle));
                                client_stream.write_all(&resp).await?;
                                continue;
                            }
                            if matches!(cmd_class, Some(SessionCommand::DeallocateAll)) {
                                client_stmts.clear();
                                let mut resp = BytesMut::new();
                                resp.put_slice(&encode_command_complete("DEALLOCATE ALL"));
                                resp.put_slice(&encode_ready_for_query(TxState::Idle));
                                client_stream.write_all(&resp).await?;
                                continue;
                            }
                            if let Some(SessionCommand::Deallocate(target_stmt)) = &cmd_class {
                                client_stmts.remove(target_stmt);
                                let mut resp = BytesMut::new();
                                resp.put_slice(&encode_command_complete("DEALLOCATE"));
                                resp.put_slice(&encode_ready_for_query(TxState::Idle));
                                client_stream.write_all(&resp).await?;
                                continue;
                            }
                        }

                        // Track SET LOCAL / set_config(..., true) variables inside the current transaction for observability correlation
                        if let Some(SessionCommand::SetLocal { key, value }) = &cmd_class {
                            tx_local_tags.insert(key.clone(), value.clone());
                        } else if let Some((key, value)) = extract_set_config_local(&sql, &[]) {
                            tx_local_tags.insert(key, value);
                        }

                        // 3. Forward SimpleQuery to checked-out backend
                        if pinned_backend.is_none() {
                            match self.checkout_backend().await {
                                Ok((mut b, p)) => {
                                    if let Err(e) = b.sync_session_vars(&session_vars).await {
                                        if let Some(ref ha) = self.ha {
                                            ha.trigger_reactive_failover(FailoverReason::TcpError);
                                            self.discard_backend(b, p);
                                            let mut err_resp = BytesMut::new();
                                            err_resp.put_slice(&encode_error_response(
                                                "ERROR",
                                                "57P01",
                                                &format!("SpectraPG HA: upstream session sync failed during failover: {}", e),
                                            ));
                                            err_resp.put_slice(&encode_ready_for_query(TxState::Idle));
                                            client_stream.write_all(&err_resp).await?;
                                            continue;
                                        }
                                        self.discard_backend(b, p);
                                        return Err(e);
                                    }
                                    self.update_client_backend_state(client_id, Some(&b), b.tx_state);
                                    pinned_backend = Some((b, p));
                                }
                                Err(e) => {
                                    if e.downcast_ref::<HaWaitError>().is_some() {
                                        let mut err_resp = BytesMut::new();
                                        err_resp.put_slice(&encode_error_response(
                                            "ERROR",
                                            "57P03",
                                            &e.to_string(),
                                        ));
                                        err_resp.put_slice(&encode_ready_for_query(TxState::Idle));
                                        client_stream.write_all(&err_resp).await?;
                                        continue;
                                    }
                                    return Err(e);
                                }
                            }
                        }

                        if matches!(cmd_class, Some(SessionCommand::Begin)) && current_tx_id.is_none()
                        {
                            let tx_id = self.next_tx_id.fetch_add(1, Ordering::Relaxed);
                            current_tx_id = Some(tx_id);
                            self.total_transactions.fetch_add(1, Ordering::Relaxed);
                        }

                        let idle_before_ms = last_ready_in_tx_instant
                            .take()
                            .map(|inst| inst.elapsed().as_millis() as u64);
                        let start = Instant::now();

                        let io_res: Result<(Vec<WireFrame>, TxState)> = {
                            let (backend, _) = pinned_backend.as_mut().unwrap();
                            match backend.stream.write_all(&frame.raw).await {
                                Ok(()) => backend.read_until_ready().await,
                                Err(e) => Err(e.into()),
                            }
                        };
                        let (frames, tx_state) = match io_res {
                            Ok(pair) => pair,
                            Err(e) => {
                                if let Some((b, p)) = pinned_backend.take() {
                                    self.discard_backend(b, p);
                                }
                                current_tx_id = None;
                                last_ready_in_tx_instant = None;
                                tx_local_tags.clear();
                                self.update_client_backend_state(client_id, None, TxState::Idle);
                                if let Some(ref ha) = self.ha {
                                    ha.trigger_reactive_failover(FailoverReason::TcpError);
                                    let mut err_resp = BytesMut::new();
                                    err_resp.put_slice(&encode_error_response(
                                        "ERROR",
                                        "57P01",
                                        &format!("SpectraPG HA: upstream primary connection lost: {}", e),
                                    ));
                                    err_resp.put_slice(&encode_ready_for_query(TxState::Idle));
                                    client_stream.write_all(&err_resp).await?;
                                    continue;
                                }
                                return Err(e);
                            }
                        };
                        let duration_us = start.elapsed().as_micros() as u64;

                        // Forward all backend frames to client & tap for observability
                        let mut out_bytes = BytesMut::new();
                        let mut rows_returned = 0u64;
                        let mut row_fields = Vec::new();
                        let mut sample_first_row = Vec::new();
                        let mut column_byte_totals = Vec::new();
                        let mut maybe_error = None;

                        for bf in &frames {
                            out_bytes.put_slice(&bf.raw);
                            match BackendMessage::parse(bf)? {
                                BackendMessage::RowDescription { fields } => {
                                    column_byte_totals = vec![0usize; fields.len()];
                                    row_fields = fields;
                                }
                                BackendMessage::DataRow { columns } => {
                                    rows_returned += 1;
                                    for (idx, col) in columns.iter().enumerate() {
                                        if let Some(b) = col {
                                            if let Some(tot) = column_byte_totals.get_mut(idx) {
                                                *tot += b.len();
                                            }
                                        }
                                    }
                                    if sample_first_row.is_empty() {
                                        sample_first_row = columns;
                                    }
                                }
                                BackendMessage::ErrorResponse(e) => {
                                    maybe_error = Some(e);
                                }
                                _ => {}
                            }
                        }

                        let wire_bytes = out_bytes.len();
                        let discard_for_ha = maybe_error
                            .as_ref()
                            .map(|e| self.inspect_backend_error_for_ha(e))
                            .unwrap_or(false);
                        client_stream.write_all(&out_bytes).await?;

                        self.total_queries.fetch_add(1, Ordering::Relaxed);
                        let stmt_hash = compute_statement_hash(&sql, &[]);
                        let mut combined_tags = session_vars.clone();
                        for (k, v) in &tx_local_tags {
                            combined_tags.insert(k.clone(), v.clone());
                        }
                        self.observe.tap_wire_event(WireTapEvent {
                            client_id,
                            peer_addr: peer_addr.to_string(),
                            application_name: application_name.clone(),
                            database: database.to_string(),
                            user: user.to_string(),
                            tx_id: current_tx_id,
                            statement_hash: stmt_hash,
                            sql,
                            param_oids: vec![],
                            param_formats: vec![],
                            raw_params: vec![],
                            row_fields,
                            sample_first_row,
                            column_byte_totals,
                            rows_returned,
                            wire_bytes,
                            duration_us,
                            idle_before_query_ms: idle_before_ms,
                            cache_hit: false,
                            error: maybe_error,
                            timestamp_ms: Utc::now().timestamp_millis().max(0) as u64,
                            session_tags: combined_tags,
                        });

                        if tx_state == TxState::Idle || discard_for_ha {
                            tx_local_tags.clear();
                        }

                        if discard_for_ha {
                            current_tx_id = None;
                            last_ready_in_tx_instant = None;
                            self.update_client_backend_state(client_id, None, TxState::Idle);
                            if let Some((b, p)) = pinned_backend.take() {
                                self.discard_backend(b, p);
                            }
                        } else if tx_state == TxState::Idle
                            && self.config.pool_mode == PoolMode::Transaction
                        {
                            current_tx_id = None;
                            last_ready_in_tx_instant = None;
                            self.update_client_backend_state(client_id, None, TxState::Idle);
                            if let Some((b, p)) = pinned_backend.take() {
                                self.checkin_backend(b, p).await;
                            }
                        } else {
                            if let Some((ref b, _)) = pinned_backend {
                                self.update_client_backend_state(client_id, Some(b), tx_state);
                            }
                            if current_tx_id.is_none() && tx_state != TxState::Idle {
                                current_tx_id =
                                    Some(self.next_tx_id.fetch_add(1, Ordering::Relaxed));
                                self.total_transactions.fetch_add(1, Ordering::Relaxed);
                            }
                            if tx_state != TxState::Idle {
                                last_ready_in_tx_instant = Some(Instant::now());
                            }
                        }
                    }

                    FrontendMessage::Parse {
                        stmt_name,
                        query,
                        param_oids,
                    } => {
                        let global_name = compute_statement_hash_scoped(
                            &query,
                            &param_oids,
                            session_vars.get("search_path").map(String::as_str),
                        );
                        let existing_def =
                            self.global_statements.read().get(&global_name).cloned();

                        let mut client_def = existing_def.unwrap_or_else(|| CachedStatementDef {
                            global_name: global_name.clone(),
                            sql: query.clone(),
                            param_oids: param_oids.clone(),
                            param_desc_raw: None,
                            row_desc_raw: None,
                            row_fields: Vec::new(),
                        });
                        // Preserve THIS request's raw SQL (including any per-request SQLCommenter
                        // `/* traceparent='...' */` tags) in `client_stmts` while keeping
                        // comment-stripped normalized SQL in `global_statements` so trace tags
                        // never leak across requests on a `SPECTRA_<hash>` cache hit.
                        client_def.sql = query.clone();

                        client_stmts.insert(stmt_name.clone(), client_def.clone());
                        self.global_statements
                            .write()
                            .entry(global_name.clone())
                            .or_insert_with(|| {
                                let mut global_def = client_def.clone();
                                global_def.sql = normalize_sql(&query);
                                global_def
                            });

                        // Ensure backend is checked out for this extended protocol pipeline
                        if pinned_backend.is_none() {
                            match self.checkout_backend().await {
                                Ok((mut b, p)) => {
                                    b.sync_session_vars(&session_vars).await?;
                                    self.update_client_backend_state(client_id, Some(&b), b.tx_state);
                                    pinned_backend = Some((b, p));
                                }
                                Err(e) => {
                                    if e.downcast_ref::<HaWaitError>().is_some() {
                                        let mut err_resp = BytesMut::new();
                                        err_resp.put_slice(&encode_error_response(
                                            "ERROR",
                                            "57P03",
                                            &e.to_string(),
                                        ));
                                        client_stream.write_all(&err_resp).await?;
                                        continue;
                                    }
                                    return Err(e);
                                }
                            }
                        }
                        let (backend, _) = pinned_backend.as_mut().unwrap();

                        if self.config.global_statement_cache
                            && backend.prepared_statements.contains(&global_name)
                        {
                            self.statement_cache_hits.fetch_add(1, Ordering::Relaxed);
                        }

                        if !backend.prepared_statements.contains(&global_name) {
                            if let Some(evict_close) = backend.record_prepared_statement(
                                global_name.clone(),
                                self.config.max_cached_statements_per_backend,
                            ) {
                                pending_backend_bytes.put_slice(&evict_close);
                                injected_close_completes += 1;
                            }
                            let stripped_sql = strip_sql_block_comments(&query);
                            let backend_sql = if self.config.global_statement_cache
                                && !stripped_sql.is_empty()
                            {
                                stripped_sql.as_str()
                            } else {
                                query.as_str()
                            };
                            let rewritten_parse =
                                encode_parse_frame(&global_name, backend_sql, &param_oids);
                            pending_backend_bytes.put_slice(&rewritten_parse);
                        } else {
                            // Backend already has `global_name` prepared!
                            // Send `ParseComplete ('1')` directly to client ahead of backend response!
                            client_stream.write_all(&encode_parse_complete()).await?;
                        }
                    }

                    FrontendMessage::Describe { target, name } => {
                        if target == b'S' {
                            if let Some(def) = client_stmts.get(&name) {
                                if let (Some(p_raw), Some(r_raw)) =
                                    (&def.param_desc_raw, &def.row_desc_raw)
                                {
                                    // Serve Describe('S') directly from global cache!
                                    client_stream.write_all(p_raw).await?;
                                    client_stream.write_all(r_raw).await?;
                                    self.statement_cache_hits.fetch_add(1, Ordering::Relaxed);
                                    continue;
                                }
                                pending_describe_stmt = Some(name.clone());
                                let rewritten = encode_describe_frame(b'S', &def.global_name);
                                pending_backend_bytes.put_slice(&rewritten);
                                continue;
                            }
                        }
                        pending_backend_bytes.put_slice(&frame.raw);
                    }

                    FrontendMessage::Bind {
                        portal_name,
                        stmt_name,
                        param_formats,
                        params,
                        ..
                    } => {
                        if pinned_backend.is_none() {
                            match self.checkout_backend().await {
                                Ok((mut b, p)) => {
                                    b.sync_session_vars(&session_vars).await?;
                                    self.update_client_backend_state(client_id, Some(&b), b.tx_state);
                                    pinned_backend = Some((b, p));
                                }
                                Err(e) => {
                                    if e.downcast_ref::<HaWaitError>().is_some() {
                                        let mut err_resp = BytesMut::new();
                                        err_resp.put_slice(&encode_error_response(
                                            "ERROR",
                                            "57P03",
                                            &e.to_string(),
                                        ));
                                        client_stream.write_all(&err_resp).await?;
                                        continue;
                                    }
                                    return Err(e);
                                }
                            }
                        }
                        let (backend, _) = pinned_backend.as_mut().unwrap();

                        if let Some(def) = client_stmts.get(&stmt_name).cloned() {
                            let mut cache_hit = true;
                            if !backend.prepared_statements.contains(&def.global_name) {
                                // This backend connection doesn't have `SPECTRA_<hash>` yet!
                                // Transparently pipeline `Parse(SPECTRA_<hash>)` right before `Bind`!
                                if let Some(evict_close) = backend.record_prepared_statement(
                                    def.global_name.clone(),
                                    self.config.max_cached_statements_per_backend,
                                ) {
                                    pending_backend_bytes.put_slice(&evict_close);
                                    injected_close_completes += 1;
                                }
                                let auto_parse = encode_parse_frame(
                                    &def.global_name,
                                    &def.sql,
                                    &def.param_oids,
                                );
                                pending_backend_bytes.put_slice(&auto_parse);
                                injected_parse_completes += 1;
                                cache_hit = false;
                            } else {
                                self.statement_cache_hits.fetch_add(1, Ordering::Relaxed);
                            }

                            let rewritten_bind =
                                rewrite_bind_frame_stmt(&frame, &def.global_name)?;
                            pending_backend_bytes.put_slice(&rewritten_bind);
                            client_portals.insert(
                                portal_name,
                                (def.clone(), param_formats.clone(), params.clone()),
                            );
                            pending_tap_meta = Some((def, param_formats, params, cache_hit));
                        } else {
                            pending_backend_bytes.put_slice(&frame.raw);
                        }
                    }

                    FrontendMessage::Execute { portal_name, .. } => {
                        if pending_tap_meta.is_none() {
                            if let Some((def, pf, pr)) = client_portals.get(&portal_name).cloned() {
                                pending_tap_meta = Some((def, pf, pr, true));
                            }
                        }
                        pending_backend_bytes.put_slice(&frame.raw);
                    }

                    FrontendMessage::Close { target, name } => {
                        if target == b'S' {
                            // Keep the global `SPECTRA_*` statement alive on the backend so other
                            // clients/transactions can reuse it, and reply `CloseComplete ('3')`!
                            client_stmts.remove(&name);
                            client_stream.write_all(&encode_close_complete()).await?;
                        } else {
                            client_portals.remove(&name);
                            pending_backend_bytes.put_slice(&frame.raw);
                        }
                    }

                    FrontendMessage::Flush => {
                        if !pending_backend_bytes.is_empty() {
                            if let Some((backend, _)) = pinned_backend.as_mut() {
                                backend.stream.write_all(&pending_backend_bytes).await?;
                                pending_backend_bytes.clear();
                            }
                        }
                    }

                    FrontendMessage::Sync => {
                        if pinned_backend.is_none() && pending_backend_bytes.is_empty() {
                            // Client sent Sync when all preceding frames (e.g. cached Parse/Describe/Close)
                            // were answered directly from the Global Statement Cache!
                            client_stream
                                .write_all(&encode_ready_for_query(TxState::Idle))
                                .await?;
                            continue;
                        }

                        if pinned_backend.is_none() {
                            match self.checkout_backend().await {
                                Ok((mut b, p)) => {
                                    b.sync_session_vars(&session_vars).await?;
                                    self.update_client_backend_state(client_id, Some(&b), b.tx_state);
                                    pinned_backend = Some((b, p));
                                }
                                Err(e) => {
                                    if e.downcast_ref::<HaWaitError>().is_some() {
                                        pending_backend_bytes.clear();
                                        injected_parse_completes = 0;
                                        injected_close_completes = 0;
                                        pending_describe_stmt = None;
                                        pending_tap_meta = None;
                                        let mut err_resp = BytesMut::new();
                                        err_resp.put_slice(&encode_error_response(
                                            "ERROR",
                                            "57P03",
                                            &e.to_string(),
                                        ));
                                        err_resp.put_slice(&encode_ready_for_query(TxState::Idle));
                                        client_stream.write_all(&err_resp).await?;
                                        continue;
                                    }
                                    return Err(e);
                                }
                            }
                        }

                        pending_backend_bytes.put_slice(&encode_sync_frame());
                        let idle_before_ms = last_ready_in_tx_instant
                            .take()
                            .map(|inst| inst.elapsed().as_millis() as u64);
                        let start = Instant::now();

                        let io_res: Result<(Vec<WireFrame>, TxState)> = {
                            let (backend, _) = pinned_backend.as_mut().unwrap();
                            let w = backend.stream.write_all(&pending_backend_bytes).await;
                            pending_backend_bytes.clear();
                            match w {
                                Ok(()) => backend.read_until_ready().await,
                                Err(e) => Err(e.into()),
                            }
                        };
                        let (frames, tx_state) = match io_res {
                            Ok(pair) => pair,
                            Err(e) => {
                                injected_parse_completes = 0;
                                injected_close_completes = 0;
                                pending_describe_stmt = None;
                                pending_tap_meta = None;
                                if let Some((b, p)) = pinned_backend.take() {
                                    self.discard_backend(b, p);
                                }
                                current_tx_id = None;
                                last_ready_in_tx_instant = None;
                                tx_local_tags.clear();
                                self.update_client_backend_state(client_id, None, TxState::Idle);
                                if let Some(ref ha) = self.ha {
                                    ha.trigger_reactive_failover(FailoverReason::TcpError);
                                    let mut err_resp = BytesMut::new();
                                    err_resp.put_slice(&encode_error_response(
                                        "ERROR",
                                        "57P01",
                                        &format!("SpectraPG HA: upstream primary connection lost: {}", e),
                                    ));
                                    err_resp.put_slice(&encode_ready_for_query(TxState::Idle));
                                    client_stream.write_all(&err_resp).await?;
                                    continue;
                                }
                                return Err(e);
                            }
                        };
                        let duration_us = start.elapsed().as_micros() as u64;

                        let mut out_bytes = BytesMut::new();
                        let mut rows_returned = 0u64;
                        let mut row_fields = Vec::new();
                        let mut sample_first_row = Vec::new();
                        let mut column_byte_totals = Vec::new();
                        let mut maybe_error = None;
                        let mut captured_param_desc: Option<Bytes> = None;
                        let mut captured_row_desc: Option<Bytes> = None;

                        for bf in &frames {
                            // Strip synthetic `ParseComplete ('1')` frames generated by our auto-Parse injection
                            if bf.tag == b'1' && injected_parse_completes > 0 {
                                injected_parse_completes -= 1;
                                continue;
                            }
                            if bf.tag == b'3' && injected_close_completes > 0 {
                                injected_close_completes -= 1;
                                continue;
                            }
                            out_bytes.put_slice(&bf.raw);

                            match BackendMessage::parse(bf)? {
                                BackendMessage::ParameterDescription { .. } => {
                                    captured_param_desc = Some(bf.raw.clone());
                                }
                                BackendMessage::RowDescription { fields } => {
                                    captured_row_desc = Some(bf.raw.clone());
                                    column_byte_totals = vec![0usize; fields.len()];
                                    row_fields = fields;
                                }
                                BackendMessage::NoData => {
                                    captured_row_desc = Some(bf.raw.clone());
                                }
                                BackendMessage::DataRow { columns } => {
                                    rows_returned += 1;
                                    for (idx, col) in columns.iter().enumerate() {
                                        if let Some(b) = col {
                                            if let Some(tot) = column_byte_totals.get_mut(idx) {
                                                *tot += b.len();
                                            }
                                        }
                                    }
                                    if sample_first_row.is_empty() {
                                        sample_first_row = columns;
                                    }
                                }
                                BackendMessage::ErrorResponse(e) => {
                                    maybe_error = Some(e);
                                }
                                _ => {}
                            }
                        }
                        injected_parse_completes = 0;
                        injected_close_completes = 0;

                        // Update global statement cache if Describe('S') returned ParameterDescription + RowDescription
                        if let (Some(p_raw), Some(r_raw)) = (captured_param_desc, captured_row_desc)
                        {
                            if let Some(desc_stmt_name) = pending_describe_stmt.take() {
                                if let Some(def) = client_stmts.get_mut(&desc_stmt_name) {
                                    def.param_desc_raw = Some(p_raw.clone());
                                    def.row_desc_raw = Some(r_raw.clone());
                                    def.row_fields = row_fields.clone();
                                    if let Some(g) =
                                        self.global_statements.write().get_mut(&def.global_name)
                                    {
                                        g.param_desc_raw = Some(p_raw);
                                        g.row_desc_raw = Some(r_raw);
                                        g.row_fields = row_fields.clone();
                                    }
                                }
                            }
                        }

                        let wire_bytes = out_bytes.len();
                        let discard_for_ha = maybe_error
                            .as_ref()
                            .map(|e| self.inspect_backend_error_for_ha(e))
                            .unwrap_or(false);
                        client_stream.write_all(&out_bytes).await?;

                        if let Some((def, param_formats, raw_params, cache_hit)) =
                            pending_tap_meta.take()
                        {
                            self.total_queries.fetch_add(1, Ordering::Relaxed);
                            // Track transaction-local SET LOCAL / set_config(..., true) issued over Extended Query
                            if maybe_error.is_none() {
                                if let Some(SessionCommand::SetLocal { key, value }) =
                                    classify_sql_command(&def.sql)
                                {
                                    tx_local_tags.insert(key, value);
                                } else if def.sql.to_ascii_lowercase().contains("set_config(") {
                                    let decoded = decode_bind_params(
                                        &param_formats,
                                        &raw_params,
                                        &def.param_oids,
                                    );
                                    if let Some((key, value)) =
                                        extract_set_config_local(&def.sql, &decoded)
                                    {
                                        tx_local_tags.insert(key, value);
                                    }
                                }
                            }
                            let fields_for_tap = if !row_fields.is_empty() {
                                row_fields
                            } else {
                                def.row_fields.clone()
                            };
                            let mut combined_tags = session_vars.clone();
                            for (k, v) in &tx_local_tags {
                                combined_tags.insert(k.clone(), v.clone());
                            }
                            self.observe.tap_wire_event(WireTapEvent {
                                client_id,
                                peer_addr: peer_addr.to_string(),
                                application_name: application_name.clone(),
                                database: database.to_string(),
                                user: user.to_string(),
                                tx_id: current_tx_id,
                                statement_hash: def.global_name,
                                sql: def.sql,
                                param_oids: def.param_oids,
                                param_formats,
                                raw_params,
                                row_fields: fields_for_tap,
                                sample_first_row,
                                column_byte_totals,
                                rows_returned,
                                wire_bytes,
                                duration_us,
                                idle_before_query_ms: idle_before_ms,
                                cache_hit,
                                error: maybe_error,
                                timestamp_ms: Utc::now().timestamp_millis().max(0) as u64,
                                session_tags: combined_tags,
                            });
                        }

                        if tx_state == TxState::Idle || discard_for_ha {
                            tx_local_tags.clear();
                        }

                        if discard_for_ha {
                            current_tx_id = None;
                            last_ready_in_tx_instant = None;
                            self.update_client_backend_state(client_id, None, TxState::Idle);
                            if let Some((b, p)) = pinned_backend.take() {
                                self.discard_backend(b, p);
                            }
                        } else if tx_state == TxState::Idle
                            && self.config.pool_mode == PoolMode::Transaction
                        {
                            current_tx_id = None;
                            last_ready_in_tx_instant = None;
                            self.update_client_backend_state(client_id, None, TxState::Idle);
                            if let Some((b, p)) = pinned_backend.take() {
                                self.checkin_backend(b, p).await;
                            }
                        } else {
                            if let Some((ref b, _)) = pinned_backend {
                                self.update_client_backend_state(client_id, Some(b), tx_state);
                            }
                            if current_tx_id.is_none() && tx_state != TxState::Idle {
                                current_tx_id =
                                    Some(self.next_tx_id.fetch_add(1, Ordering::Relaxed));
                                self.total_transactions.fetch_add(1, Ordering::Relaxed);
                            }
                            if tx_state != TxState::Idle {
                                last_ready_in_tx_instant = Some(Instant::now());
                            }
                        }
                    }

                    _ => {
                        pending_backend_bytes.put_slice(&frame.raw);
                    }
                }
            }

            let n = client_stream.read_buf(client_buf).await?;
            if n == 0 {
                if let Some((b, p)) = pinned_backend.take() {
                    self.checkin_backend(b, p).await;
                }
                return Ok(());
            }
        }
    }

    /// Routes a client `CancelRequest (80877102)` to the upstream PostgreSQL backend currently
    /// executing on behalf of the matching virtual `(process_id, secret_key)`.
    /// Returns `true` if a matching client session was found in this pool.
    pub async fn route_cancel_request(&self, virtual_pid: i32, virtual_secret: i32) -> bool {
        let matched = self
            .clients
            .read()
            .values()
            .find(|c| c.process_id == virtual_pid && c.secret_key == virtual_secret)
            .cloned();

        if let Some(client_info) = matched {
            if let Some((backend_pid, backend_secret)) = client_info.active_backend_key {
                let target_addr = self.active_upstream_addr();
                log::info!(
                    "Routing CancelRequest for client #{} (app={}) -> backend pid={} at {}",
                    client_info.client_id,
                    client_info.application_name,
                    backend_pid,
                    target_addr
                );
                if let Ok(mut s) = TcpStream::connect(&target_addr).await {
                    let pkt = StartupPacket::encode_cancel_request(backend_pid, backend_secret);
                    let _ = s.write_all(&pkt).await;
                }
            }
            return true;
        }
        false
    }

    /// Formats rows for `SHOW HA`: `(database, node, role, state, lag_bytes, rtt_ms, generation)`.
    pub fn ha_show_rows(&self, db_alias: &str) -> Vec<Vec<String>> {
        if let Some(ref ha) = self.ha {
            let snap = ha.topology_snapshot();
            let state_str = snap.ha_state.as_str().to_string();
            let gen_str = snap.upstream_generation.to_string();
            snap.nodes
                .into_iter()
                .map(|n| {
                    vec![
                        db_alias.to_string(),
                        n.node,
                        n.role.label().to_string(),
                        state_str.clone(),
                        n.role
                            .lag_bytes()
                            .map(|l| l.to_string())
                            .unwrap_or_else(|| "-".to_string()),
                        n.rtt_ms
                            .map(|r| r.to_string())
                            .unwrap_or_else(|| "-".to_string()),
                        gen_str.clone(),
                    ]
                })
                .collect()
        } else {
            vec![vec![
                db_alias.to_string(),
                self.active_upstream_addr(),
                "primary".to_string(),
                "disabled".to_string(),
                "-".to_string(),
                "-".to_string(),
                "0".to_string(),
            ]]
        }
    }

    /// Executes `PgBouncer`-compatible Admin Console commands (`SHOW POOLS`, `SHOW STATS`, `SHOW CLIENTS`,
    /// `SHOW SERVERS`, `SHOW VERSION`, `SHOW DATABASES`, `SHOW HA`, `PAUSE`, `RESUME`, `RELOAD`).
    pub fn execute_admin_command(&self, cmd: &str) -> Bytes {
        let snap = self.metrics_snapshot();
        match cmd {
            "SHOW POOLS" => encode_text_result_set(
                &[
                    "database",
                    "user",
                    "cl_active",
                    "cl_waiting",
                    "sv_active",
                    "sv_idle",
                    "maxwait",
                    "pool_mode",
                ],
                &[vec![
                    snap.database,
                    snap.user,
                    snap.active_clients.to_string(),
                    snap.waiting_clients.to_string(),
                    snap.active_backends.to_string(),
                    snap.idle_backends.to_string(),
                    "0".to_string(),
                    snap.pool_mode,
                ]],
                "SHOW",
                TxState::Idle,
            ),
            "SHOW STATS" => encode_text_result_set(
                &[
                    "database",
                    "total_xact_count",
                    "total_query_count",
                    "total_stmt_cache_hits",
                    "global_cached_stmts",
                ],
                &[vec![
                    snap.database,
                    snap.total_transactions.to_string(),
                    snap.total_queries.to_string(),
                    snap.total_statement_cache_hits.to_string(),
                    snap.global_cached_statements.to_string(),
                ]],
                "SHOW",
                TxState::Idle,
            ),
            "SHOW CLIENTS" => {
                let clients: Vec<Vec<String>> = self
                    .clients
                    .read()
                    .values()
                    .map(|c| {
                        vec![
                            c.client_id.to_string(),
                            c.user.clone(),
                            c.database.clone(),
                            c.application_name.clone(),
                            c.peer_addr.clone(),
                            format!("{:?}", c.tx_state),
                        ]
                    })
                    .collect();
                encode_text_result_set(
                    &["client_id", "user", "database", "application_name", "addr", "state"],
                    &clients,
                    "SHOW",
                    TxState::Idle,
                )
            }
            "SHOW SERVERS" => encode_text_result_set(
                &["database", "upstream_addr", "sv_active", "sv_idle", "max_pool_size"],
                &[vec![
                    snap.database,
                    self.active_upstream_addr(),
                    snap.active_backends.to_string(),
                    snap.idle_backends.to_string(),
                    snap.max_pool_size.to_string(),
                ]],
                "SHOW",
                TxState::Idle,
            ),
            "SHOW VERSION" => encode_text_result_set(
                &["version"],
                &[vec!["SpectraPG 0.1.0 (PgBouncer-Compatible Wire Pooler)".to_string()]],
                "SHOW",
                TxState::Idle,
            ),
            "SHOW DATABASES" => {
                let ha_state_str = self
                    .ha
                    .as_ref()
                    .map(|h| h.current_state().as_str().to_string())
                    .unwrap_or_else(|| "disabled".to_string());
                let active_up = self.active_upstream_addr();
                encode_text_result_set(
                    &[
                        "name",
                        "host",
                        "pool_size",
                        "current_connections",
                        "paused",
                        "ha_state",
                        "active_upstream",
                    ],
                    &[vec![
                        snap.database,
                        active_up.clone(),
                        snap.max_pool_size.to_string(),
                        (snap.active_backends + snap.idle_backends).to_string(),
                        if snap.paused { "1" } else { "0" }.to_string(),
                        ha_state_str,
                        active_up,
                    ]],
                    "SHOW",
                    TxState::Idle,
                )
            }
            "SHOW HA" => {
                let rows = self.ha_show_rows(&snap.database);
                encode_text_result_set(
                    &[
                        "database",
                        "node",
                        "role",
                        "state",
                        "lag_bytes",
                        "rtt_ms",
                        "generation",
                    ],
                    &rows,
                    "SHOW",
                    TxState::Idle,
                )
            }
            "SHOW CONFIG" => encode_text_result_set(
                &["key", "value", "changeable"],
                &[
                    vec![
                        "pool_mode".to_string(),
                        snap.pool_mode,
                        "yes".to_string(),
                    ],
                    vec![
                        "default_pool_size".to_string(),
                        snap.max_pool_size.to_string(),
                        "yes".to_string(),
                    ],
                    vec![
                        "global_statement_cache".to_string(),
                        self.config.global_statement_cache.to_string(),
                        "yes".to_string(),
                    ],
                    vec![
                        "max_cached_statements_per_backend".to_string(),
                        self.config.max_cached_statements_per_backend.to_string(),
                        "yes".to_string(),
                    ],
                ],
                "SHOW",
                TxState::Idle,
            ),
            "PAUSE" => {
                self.paused.store(true, Ordering::Relaxed);
                let mut b = BytesMut::new();
                b.put_slice(&encode_command_complete("PAUSE"));
                b.put_slice(&encode_ready_for_query(TxState::Idle));
                b.freeze()
            }
            "RESUME" => {
                self.paused.store(false, Ordering::Relaxed);
                let mut b = BytesMut::new();
                b.put_slice(&encode_command_complete("RESUME"));
                b.put_slice(&encode_ready_for_query(TxState::Idle));
                b.freeze()
            }
            "RELOAD" => {
                let mut b = BytesMut::new();
                b.put_slice(&encode_command_complete("RELOAD"));
                b.put_slice(&encode_ready_for_query(TxState::Idle));
                b.freeze()
            }
            other => {
                let mut b = BytesMut::new();
                b.put_slice(&encode_error_response(
                    "ERROR",
                    "42601",
                    &format!("Unsupported SpectraPG admin command: {}", other),
                ));
                b.put_slice(&encode_ready_for_query(TxState::Idle));
                b.freeze()
            }
        }
    }
}

/// Generates a cryptographically random, non-zero 32-bit `CancelRequest` secret key
/// so clients in one database cannot predict or forge cancel keys for another database.
fn generate_cancel_secret_key() -> i32 {
    let rng = ring::rand::SystemRandom::new();
    let mut bytes = [0u8; 4];
    if ring::rand::SecureRandom::fill(&rng, &mut bytes).is_ok() {
        let v = i32::from_be_bytes(bytes);
        if v != 0 {
            return v;
        }
    }
    let u = uuid::Uuid::new_v4();
    let b = u.as_bytes();
    let v = i32::from_be_bytes([b[0], b[1], b[2], b[3]]);
    if v == 0 { 1 } else { v }
}

/// Aggregated + per-database pool statistics returned by `PoolRouter::metrics_snapshot()`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolRouterMetricsSnapshot {
    pub active_clients: usize,
    pub waiting_clients: usize,
    pub active_backends: usize,
    pub idle_backends: usize,
    pub total_transactions: u64,
    pub total_queries: u64,
    pub total_statement_cache_hits: u64,
    pub global_cached_statements: usize,
    pub paused: bool,
    pub pools: Vec<PoolMetricsSnapshot>,
}

/// Strict exact-match multi-database PGv3 router.
///
/// Each registered database owns an isolated `TransactionPool` (dedicated backend connections,
/// semaphore, prepared statement cache, and `ObservabilityEngine`). There is no wildcard (`"*"`)
/// routing and no default/fallback database: every client connection must exactly match a
/// configured database name (or an `admin_databases` console name), otherwise it is rejected at
/// startup with PostgreSQL `FATAL 3D000`.
#[derive(Clone)]
pub struct PoolRouter {
    pools: Arc<RwLock<BTreeMap<String, Arc<TransactionPool>>>>,
    admin_databases: Vec<String>,
    next_client_id: Arc<AtomicU64>,
}

impl PoolRouter {
    pub fn new(admin_databases: Vec<String>) -> Self {
        Self {
            pools: Arc::new(RwLock::new(BTreeMap::new())),
            admin_databases,
            next_client_id: Arc::new(AtomicU64::new(1)),
        }
    }

    pub fn shared_client_id_counter(&self) -> Arc<AtomicU64> {
        self.next_client_id.clone()
    }

    /// Registers an isolated `TransactionPool` under an exact database alias, attaching the
    /// router's shared client ID counter so virtual PIDs never collide across pools.
    pub fn register_pool(
        &self,
        db_name: impl Into<String>,
        pool: TransactionPool,
    ) -> Arc<TransactionPool> {
        let arc = Arc::new(pool.with_shared_client_id_counter(self.next_client_id.clone()));
        self.pools.write().insert(db_name.into(), arc.clone());
        arc
    }

    pub fn get_pool(&self, db_name: &str) -> Option<Arc<TransactionPool>> {
        self.pools.read().get(db_name).cloned()
    }

    pub fn database_names(&self) -> Vec<String> {
        self.pools.read().keys().cloned().collect()
    }

    pub fn has_any_ha_enabled(&self) -> bool {
        self.pools
            .read()
            .values()
            .any(|p| p.ha_coordinator().is_some())
    }

    pub fn render_ha_prometheus_metrics(&self) -> String {
        let guard = self.pools.read();
        let coords: Vec<Arc<HaCoordinator>> = guard
            .values()
            .filter_map(|p| p.ha_coordinator())
            .collect();
        if coords.is_empty() {
            return String::new();
        }
        let mut out = String::new();
        out.push_str("# HELP spectrapg_ha_state Current HA state (0=healthy, 1=switching, 2=degraded)\n");
        out.push_str("# TYPE spectrapg_ha_state gauge\n");
        out.push_str("# HELP spectrapg_ha_switchovers_total Total HA primary switchovers by trigger reason\n");
        out.push_str("# TYPE spectrapg_ha_switchovers_total counter\n");
        out.push_str("# HELP spectrapg_ha_switchover_duration_seconds Duration of the last completed HA switchover in seconds\n");
        out.push_str("# TYPE spectrapg_ha_switchover_duration_seconds gauge\n");
        out.push_str("# HELP spectrapg_ha_held_transactions Current number of client transactions held during HA switchover\n");
        out.push_str("# TYPE spectrapg_ha_held_transactions gauge\n");
        out.push_str("# HELP spectrapg_ha_node_up Whether a candidate HA node is reachable (1=up, 0=down)\n");
        out.push_str("# TYPE spectrapg_ha_node_up gauge\n");
        out.push_str("# HELP spectrapg_ha_replica_lag_bytes Observed WAL replication lag in bytes for replica nodes\n");
        out.push_str("# TYPE spectrapg_ha_replica_lag_bytes gauge\n");
        for c in coords {
            out.push_str(&c.render_prometheus_metrics());
        }
        out
    }

    pub fn metrics_snapshot(&self) -> PoolRouterMetricsSnapshot {
        let guard = self.pools.read();
        let mut pools = Vec::with_capacity(guard.len());
        let mut active_clients = 0usize;
        let mut waiting_clients = 0usize;
        let mut active_backends = 0usize;
        let mut idle_backends = 0usize;
        let mut total_transactions = 0u64;
        let mut total_queries = 0u64;
        let mut total_statement_cache_hits = 0u64;
        let mut global_cached_statements = 0usize;
        let mut all_paused = !guard.is_empty();

        for (alias, pool) in guard.iter() {
            let mut snap = pool.metrics_snapshot();
            snap.database = alias.clone();
            active_clients += snap.active_clients;
            waiting_clients += snap.waiting_clients;
            active_backends += snap.active_backends;
            idle_backends += snap.idle_backends;
            total_transactions += snap.total_transactions;
            total_queries += snap.total_queries;
            total_statement_cache_hits += snap.total_statement_cache_hits;
            global_cached_statements += snap.global_cached_statements;
            if !snap.paused {
                all_paused = false;
            }
            pools.push(snap);
        }

        PoolRouterMetricsSnapshot {
            active_clients,
            waiting_clients,
            active_backends,
            idle_backends,
            total_transactions,
            total_queries,
            total_statement_cache_hits,
            global_cached_statements,
            paused: all_paused,
            pools,
        }
    }

    /// Routes a `CancelRequest` strictly to the pool owning `(virtual_pid, virtual_secret)`.
    pub async fn route_cancel_request(&self, virtual_pid: i32, virtual_secret: i32) {
        let pools: Vec<Arc<TransactionPool>> = self.pools.read().values().cloned().collect();
        for pool in pools {
            if pool.route_cancel_request(virtual_pid, virtual_secret).await {
                return;
            }
        }
    }

    /// Accepts a PGv3 client stream, parses `StartupPacket`, and strictly routes by exact database name.
    pub async fn handle_client_stream<S: AsyncWireStream>(
        &self,
        mut client_stream: S,
        peer_addr: String,
    ) -> Result<()> {
        let mut client_buf = BytesMut::with_capacity(8192);

        let startup_params = 'startup: loop {
            while let Some(pkt) = StartupPacket::try_read(&mut client_buf)? {
                match pkt {
                    StartupPacket::SslRequest | StartupPacket::GssEncRequest => {
                        client_stream.write_all(&encode_ssl_rejection()).await?;
                    }
                    StartupPacket::CancelRequest {
                        process_id,
                        secret_key,
                    } => {
                        self.route_cancel_request(process_id, secret_key).await;
                        return Ok(());
                    }
                    StartupPacket::StartupMessage { params, .. } => {
                        break 'startup params;
                    }
                }
            }
            let n = client_stream.read_buf(&mut client_buf).await?;
            if n == 0 {
                return Ok(());
            }
        };

        let user = startup_params
            .get("user")
            .cloned()
            .unwrap_or_else(|| "postgres".to_string());
        let database = startup_params
            .get("database")
            .cloned()
            .unwrap_or_else(|| user.clone());
        let application_name = startup_params
            .get("application_name")
            .cloned()
            .unwrap_or_else(|| "standalone-client".to_string());

        if self
            .admin_databases
            .iter()
            .any(|d| d.eq_ignore_ascii_case(&database))
        {
            return self
                .handle_admin_session(client_stream, client_buf, application_name)
                .await;
        }

        if let Some(pool) = self.get_pool(&database) {
            pool.handle_startup_session(client_stream, client_buf, peer_addr, startup_params)
                .await
        } else {
            let err = encode_error_response(
                "FATAL",
                "3D000",
                &format!("database \"{}\" is not configured in SpectraPG", database),
            );
            let _ = client_stream.write_all(&err).await;
            Ok(())
        }
    }

    async fn handle_admin_session<S: AsyncWireStream>(
        &self,
        mut client_stream: S,
        mut client_buf: BytesMut,
        application_name: String,
    ) -> Result<()> {
        let client_id = self.next_client_id.fetch_add(1, Ordering::Relaxed);
        let v_pid = (10_000 + (client_id as i32) % 80_000).abs();
        let v_secret = generate_cancel_secret_key();

        let mut handshake = BytesMut::with_capacity(256);
        handshake.put_slice(&encode_auth_ok());
        handshake.put_slice(&encode_parameter_status("server_version", "16.0 (SpectraPG)"));
        handshake.put_slice(&encode_parameter_status("server_encoding", "UTF8"));
        handshake.put_slice(&encode_parameter_status("client_encoding", "UTF8"));
        handshake.put_slice(&encode_parameter_status("application_name", &application_name));
        handshake.put_slice(&encode_backend_key_data(v_pid, v_secret));
        handshake.put_slice(&encode_ready_for_query(TxState::Idle));
        client_stream.write_all(&handshake).await?;

        loop {
            while let Some(frame) = WireFrame::try_read(&mut client_buf)? {
                match FrontendMessage::parse(&frame)? {
                    FrontendMessage::Terminate => return Ok(()),
                    FrontendMessage::SimpleQuery { sql } => {
                        let cmd = match classify_sql_command(&sql) {
                            Some(SessionCommand::AdminCommand(c)) => c,
                            _ => sql.trim().trim_end_matches(';').to_ascii_uppercase(),
                        };
                        let resp = self.execute_admin_command(&cmd);
                        client_stream.write_all(&resp).await?;
                    }
                    FrontendMessage::Sync => {
                        client_stream
                            .write_all(&encode_ready_for_query(TxState::Idle))
                            .await?;
                    }
                    _ => {}
                }
            }
            let n = client_stream.read_buf(&mut client_buf).await?;
            if n == 0 {
                return Ok(());
            }
        }
    }

    /// Executes multi-database `PgBouncer`-compatible admin console commands strictly on `admin_databases`.
    pub fn execute_admin_command(&self, cmd: &str) -> Bytes {
        let snap = self.metrics_snapshot();
        let upper = cmd.to_ascii_uppercase();
        if let Some(target) = upper.strip_prefix("PAUSE ") {
            let db_name = cmd[cmd.len() - target.len()..].trim();
            if let Some(pool) = self.get_pool(db_name) {
                pool.set_paused(true);
                let mut b = BytesMut::new();
                b.put_slice(&encode_command_complete("PAUSE"));
                b.put_slice(&encode_ready_for_query(TxState::Idle));
                return b.freeze();
            } else {
                let mut b = BytesMut::new();
                b.put_slice(&encode_error_response(
                    "ERROR",
                    "3D000",
                    &format!("database \"{}\" is not configured in SpectraPG", db_name),
                ));
                b.put_slice(&encode_ready_for_query(TxState::Idle));
                return b.freeze();
            }
        }
        if let Some(target) = upper.strip_prefix("RESUME ") {
            let db_name = cmd[cmd.len() - target.len()..].trim();
            if let Some(pool) = self.get_pool(db_name) {
                pool.set_paused(false);
                let mut b = BytesMut::new();
                b.put_slice(&encode_command_complete("RESUME"));
                b.put_slice(&encode_ready_for_query(TxState::Idle));
                return b.freeze();
            } else {
                let mut b = BytesMut::new();
                b.put_slice(&encode_error_response(
                    "ERROR",
                    "3D000",
                    &format!("database \"{}\" is not configured in SpectraPG", db_name),
                ));
                b.put_slice(&encode_ready_for_query(TxState::Idle));
                return b.freeze();
            }
        }

        match upper.as_str() {
            "SHOW POOLS" => {
                let rows: Vec<Vec<String>> = snap
                    .pools
                    .into_iter()
                    .map(|p| {
                        vec![
                            p.database,
                            p.user,
                            p.active_clients.to_string(),
                            p.waiting_clients.to_string(),
                            p.active_backends.to_string(),
                            p.idle_backends.to_string(),
                            "0".to_string(),
                            p.pool_mode,
                        ]
                    })
                    .collect();
                encode_text_result_set(
                    &[
                        "database",
                        "user",
                        "cl_active",
                        "cl_waiting",
                        "sv_active",
                        "sv_idle",
                        "maxwait",
                        "pool_mode",
                    ],
                    &rows,
                    "SHOW",
                    TxState::Idle,
                )
            }
            "SHOW STATS" => {
                let rows: Vec<Vec<String>> = snap
                    .pools
                    .into_iter()
                    .map(|p| {
                        vec![
                            p.database,
                            p.total_transactions.to_string(),
                            p.total_queries.to_string(),
                            p.total_statement_cache_hits.to_string(),
                            p.global_cached_statements.to_string(),
                        ]
                    })
                    .collect();
                encode_text_result_set(
                    &[
                        "database",
                        "total_xact_count",
                        "total_query_count",
                        "total_stmt_cache_hits",
                        "global_cached_stmts",
                    ],
                    &rows,
                    "SHOW",
                    TxState::Idle,
                )
            }
            "SHOW CLIENTS" => {
                let mut rows = Vec::new();
                for pool in self.pools.read().values() {
                    for c in pool.client_sessions() {
                        rows.push(vec![
                            c.client_id.to_string(),
                            c.user,
                            c.database,
                            c.application_name,
                            c.peer_addr,
                            format!("{:?}", c.tx_state),
                        ]);
                    }
                }
                encode_text_result_set(
                    &["client_id", "user", "database", "application_name", "addr", "state"],
                    &rows,
                    "SHOW",
                    TxState::Idle,
                )
            }
            "SHOW SERVERS" => {
                let guard = self.pools.read();
                let rows: Vec<Vec<String>> = guard
                    .iter()
                    .map(|(alias, pool)| {
                        let p = pool.metrics_snapshot();
                        vec![
                            alias.clone(),
                            pool.active_upstream_addr(),
                            p.active_backends.to_string(),
                            p.idle_backends.to_string(),
                            p.max_pool_size.to_string(),
                        ]
                    })
                    .collect();
                encode_text_result_set(
                    &["database", "upstream_addr", "sv_active", "sv_idle", "max_pool_size"],
                    &rows,
                    "SHOW",
                    TxState::Idle,
                )
            }
            "SHOW DATABASES" => {
                let guard = self.pools.read();
                let rows: Vec<Vec<String>> = guard
                    .iter()
                    .map(|(alias, pool)| {
                        let p = pool.metrics_snapshot();
                        let ha_state_str = pool
                            .ha_coordinator()
                            .map(|h| h.current_state().as_str().to_string())
                            .unwrap_or_else(|| "disabled".to_string());
                        let active_up = pool.active_upstream_addr();
                        vec![
                            alias.clone(),
                            active_up.clone(),
                            p.max_pool_size.to_string(),
                            (p.active_backends + p.idle_backends).to_string(),
                            if p.paused { "1" } else { "0" }.to_string(),
                            ha_state_str,
                            active_up,
                        ]
                    })
                    .collect();
                encode_text_result_set(
                    &[
                        "name",
                        "host",
                        "pool_size",
                        "current_connections",
                        "paused",
                        "ha_state",
                        "active_upstream",
                    ],
                    &rows,
                    "SHOW",
                    TxState::Idle,
                )
            }
            "SHOW HA" => {
                let guard = self.pools.read();
                let mut rows = Vec::new();
                for (alias, pool) in guard.iter() {
                    rows.extend(pool.ha_show_rows(alias));
                }
                encode_text_result_set(
                    &[
                        "database",
                        "node",
                        "role",
                        "state",
                        "lag_bytes",
                        "rtt_ms",
                        "generation",
                    ],
                    &rows,
                    "SHOW",
                    TxState::Idle,
                )
            }
            "SHOW VERSION" => encode_text_result_set(
                &["version"],
                &[vec!["SpectraPG 0.1.0 (PgBouncer-Compatible Wire Pooler)".to_string()]],
                "SHOW",
                TxState::Idle,
            ),
            "SHOW CONFIG" => {
                let dbs = self.database_names().join(",");
                encode_text_result_set(
                    &["key", "value", "changeable"],
                    &[
                        vec![
                            "configured_databases".to_string(),
                            dbs,
                            "no".to_string(),
                        ],
                        vec![
                            "admin_databases".to_string(),
                            self.admin_databases.join(","),
                            "no".to_string(),
                        ],
                        vec![
                            "strict_routing".to_string(),
                            "true".to_string(),
                            "no".to_string(),
                        ],
                    ],
                    "SHOW",
                    TxState::Idle,
                )
            }
            "PAUSE" => {
                for pool in self.pools.read().values() {
                    pool.set_paused(true);
                }
                let mut b = BytesMut::new();
                b.put_slice(&encode_command_complete("PAUSE"));
                b.put_slice(&encode_ready_for_query(TxState::Idle));
                b.freeze()
            }
            "RESUME" => {
                for pool in self.pools.read().values() {
                    pool.set_paused(false);
                }
                let mut b = BytesMut::new();
                b.put_slice(&encode_command_complete("RESUME"));
                b.put_slice(&encode_ready_for_query(TxState::Idle));
                b.freeze()
            }
            "RELOAD" => {
                let mut b = BytesMut::new();
                b.put_slice(&encode_command_complete("RELOAD"));
                b.put_slice(&encode_ready_for_query(TxState::Idle));
                b.freeze()
            }
            other => {
                let mut b = BytesMut::new();
                b.put_slice(&encode_error_response(
                    "ERROR",
                    "42601",
                    &format!("Unsupported SpectraPG admin command: {}", other),
                ));
                b.put_slice(&encode_ready_for_query(TxState::Idle));
                b.freeze()
            }
        }
    }
}

/// Formats a PostgreSQL session `SET` statement for `BackendConn::sync_session_vars`.
///
/// `search_path` requires a comma-separated list of schema identifiers (NOT a single quoted string,
/// which PostgreSQL interprets as a single literal schema name containing commas).
pub(crate) fn format_set_session_var_sql(key: &str, value: &str) -> String {
    let safe_k = key.replace('"', "");
    let trimmed_v = value.trim();
    if trimmed_v.eq_ignore_ascii_case("DEFAULT") {
        return format!("RESET {};", safe_k);
    }
    if safe_k.eq_ignore_ascii_case("search_path") {
        let schemas: Vec<String> = trimmed_v
            .split(',')
            .map(|s| s.trim().trim_matches('"').trim_matches('\''))
            .filter(|s| !s.is_empty())
            .map(|s| format!("\"{}\"", s.replace('"', "\"\"")))
            .collect();
        if schemas.is_empty() {
            return "RESET search_path;".to_string();
        }
        return format!("SET search_path = {};", schemas.join(", "));
    }
    let safe_v = trimmed_v.replace('\'', "''");
    format!("SET {} = '{}';", safe_k, safe_v)
}

/// Parses PostgreSQL `StartupMessage` `options` strings (e.g. `-csearch_path=app_schema,public`,
/// `-c search_path=app_schema,public`, or `--search_path=app_schema,public`) into session GUC pairs.
pub(crate) fn parse_startup_options(options: &str) -> HashMap<String, String> {
    let mut vars = HashMap::new();
    let mut tokens: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut chars = options.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            if let Some(next) = chars.next() {
                current.push(next);
            }
        } else if ch.is_ascii_whitespace() {
            if !current.is_empty() {
                tokens.push(std::mem::take(&mut current));
            }
        } else {
            current.push(ch);
        }
    }
    if !current.is_empty() {
        tokens.push(current);
    }

    let mut i = 0;
    while i < tokens.len() {
        let tok = &tokens[i];
        let kv = if tok == "-c" {
            i += 1;
            tokens.get(i).map(|s| s.as_str())
        } else if let Some(rest) = tok.strip_prefix("-c") {
            Some(rest)
        } else if let Some(rest) = tok.strip_prefix("--") {
            Some(rest)
        } else {
            None
        };

        if let Some(pair) = kv {
            if let Some((k, v)) = pair.split_once('=') {
                let key = k.trim().to_ascii_lowercase();
                let val = v.trim().trim_matches('\'').to_string();
                if !key.is_empty() {
                    vars.insert(key, val);
                }
            }
        }
        i += 1;
    }
    vars
}

#[cfg(test)]
mod tests {
    use super::*;
    use spectrapg_observe::ObserveConfig;

    #[test]
    fn test_postgres_url_parsing() {
        let cfg = PoolConfig::from_postgres_url(
            "postgresql://app_user:secret123@db.internal:5433/production?sslmode=disable",
            32,
        )
        .unwrap();
        assert_eq!(cfg.upstream_user, "app_user");
        assert_eq!(cfg.upstream_password.as_deref(), Some("secret123"));
        assert_eq!(cfg.upstream_addr, "db.internal:5433");
        assert_eq!(cfg.upstream_database, "production");
        assert_eq!(cfg.pool_size, 32);
    }

    #[test]
    fn test_pgbouncer_admin_commands() {
        let observe = ObservabilityEngine::new(ObserveConfig::default());
        let pool = TransactionPool::new(PoolConfig::default(), observe);

        let show_pools = pool.execute_admin_command("SHOW POOLS");
        let mut buf = BytesMut::from(&show_pools[..]);

        // Frame 1: RowDescription ('T')
        let f1 = WireFrame::try_read(&mut buf).unwrap().unwrap();
        assert_eq!(f1.tag, b'T');

        // Frame 2: DataRow ('D')
        let f2 = WireFrame::try_read(&mut buf).unwrap().unwrap();
        assert_eq!(f2.tag, b'D');

        // Frame 3: CommandComplete ('C')
        let f3 = WireFrame::try_read(&mut buf).unwrap().unwrap();
        assert_eq!(f3.tag, b'C');

        // Frame 4: ReadyForQuery ('Z')
        let f4 = WireFrame::try_read(&mut buf).unwrap().unwrap();
        assert_eq!(
            BackendMessage::fast_ready_for_query(&f4),
            Some(TxState::Idle)
        );

        // Verify PAUSE / RESUME and SHOW DATABASES / SHOW CONFIG
        let _ = pool.execute_admin_command("PAUSE");
        assert!(pool.metrics_snapshot().paused);
        let _ = pool.execute_admin_command("RESUME");
        assert!(!pool.metrics_snapshot().paused);

        let show_dbs = pool.execute_admin_command("SHOW DATABASES");
        let mut db_buf = BytesMut::from(&show_dbs[..]);
        assert_eq!(WireFrame::try_read(&mut db_buf).unwrap().unwrap().tag, b'T');

        let show_cfg = pool.execute_admin_command("SHOW CONFIG");
        let mut cfg_buf = BytesMut::from(&show_cfg[..]);
        assert_eq!(
            WireFrame::try_read(&mut cfg_buf).unwrap().unwrap().tag,
            b'T'
        );
    }

    #[test]
    fn test_format_set_session_var_sql_search_path() {
        assert_eq!(
            format_set_session_var_sql("search_path", "app_schema, public"),
            "SET search_path = \"app_schema\", \"public\";"
        );
        assert_eq!(
            format_set_session_var_sql("SEARCH_PATH", "\"$user\", public"),
            "SET search_path = \"$user\", \"public\";"
        );
        assert_eq!(
            format_set_session_var_sql("search_path", "DEFAULT"),
            "RESET search_path;"
        );
        assert_eq!(
            format_set_session_var_sql("application_name", "my-app"),
            "SET application_name = 'my-app';"
        );
    }

    #[test]
    fn test_parse_startup_options() {
        let vars = parse_startup_options("-csearch_path=app_schema,public");
        assert_eq!(
            vars.get("search_path").map(String::as_str),
            Some("app_schema,public")
        );

        let vars2 = parse_startup_options("-c search_path=analytics,public --statement_timeout=5000");
        assert_eq!(
            vars2.get("search_path").map(String::as_str),
            Some("analytics,public")
        );
        assert_eq!(
            vars2.get("statement_timeout").map(String::as_str),
            Some("5000")
        );
    }

    #[test]
    fn test_statement_hash_scoped_by_search_path() {
        let sql = "SELECT version FROM schema_migrations";
        let h_tenant_a = compute_statement_hash_scoped(sql, &[], Some("tenant_a, public"));
        let h_tenant_a_compact = compute_statement_hash_scoped(sql, &[], Some("tenant_a,public"));
        let h_tenant_b = compute_statement_hash_scoped(sql, &[], Some("tenant_b, public"));
        let h_default = compute_statement_hash(sql, &[]);

        assert_eq!(h_tenant_a, h_tenant_a_compact);
        assert_ne!(h_tenant_a, h_tenant_b);
        assert_ne!(h_tenant_a, h_default);
    }
}
