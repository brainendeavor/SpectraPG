use anyhow::{Context, Result, anyhow};
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use serde::{Deserialize, Serialize};
use serde_json::json;
use spectrapg_catalog::{CatalogCache, CatalogRegistry};
use spectrapg_observe::{
    ObservabilityEngine, ObserveConfig, ObserveRegistry, PoolPrometheusStat,
};
use spectrapg_pool::{PoolConfig, PoolMode, PoolRouter, TransactionPool};
use spectrapg_rest::{
    RestConfig, RestDatabaseTarget, handle_rest_request, handle_rest_request_routed,
};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use tokio::net::TcpListener;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerSection {
    pub listen_addr: String,
    pub admin_addr: String,
    pub rest_addr: String,
    pub enable_rest: bool,
}

impl Default for ServerSection {
    fn default() -> Self {
        Self {
            listen_addr: "0.0.0.0:6432".to_string(),
            admin_addr: "0.0.0.0:6433".to_string(),
            rest_addr: "0.0.0.0:3000".to_string(),
            enable_rest: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpstreamSection {
    pub url: String,
    pub pool_size: usize,
    pub min_idle: usize,
    pub connect_timeout_ms: u64,
    pub idle_timeout_secs: u64,
}

impl Default for UpstreamSection {
    fn default() -> Self {
        Self {
            url: "postgresql://postgres:postgres@127.0.0.1:5432/postgres".to_string(),
            pool_size: 20,
            min_idle: 2,
            connect_timeout_ms: 5000,
            idle_timeout_secs: 300,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolSection {
    pub mode: String,
    pub global_statement_cache: bool,
    pub max_cached_statements_per_backend: usize,
    pub admin_databases: Vec<String>,
}

impl Default for PoolSection {
    fn default() -> Self {
        Self {
            mode: "transaction".to_string(),
            global_statement_cache: true,
            max_cached_statements_per_backend: 512,
            admin_databases: vec!["spectrapg".to_string(), "pgbouncer".to_string()],
        }
    }
}

/// Per-database upstream & isolation settings under `[databases.<name>]`.
///
/// Wildcard (`"*"`) names and implicit defaults are forbidden; every database must be
/// configured explicitly by name.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DatabaseUpstreamSection {
    pub url: String,
    pub pool_size: Option<usize>,
    pub min_idle: Option<usize>,
    pub connect_timeout_ms: Option<u64>,
    pub idle_timeout_secs: Option<u64>,
    pub pool_mode: Option<String>,
    /// Optional allowlist of PGv3 startup `user` names authorized to connect to this database.
    #[serde(default)]
    pub allowed_users: Option<Vec<String>>,
    pub db_schema: Option<String>,
    pub anon_role: Option<String>,
    pub jwt_secret: Option<String>,
    pub max_rows: Option<usize>,
    pub enable_rest: Option<bool>,
}

/// Fully resolved, isolated configuration for a single configured database.
#[derive(Debug, Clone)]
pub struct ResolvedDatabaseConfig {
    pub name: String,
    pub url: String,
    pub pool_config: PoolConfig,
    pub rest_config: RestConfig,
    pub enable_rest: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SpectraPgConfig {
    #[serde(default)]
    pub server: ServerSection,
    #[serde(default)]
    pub upstream: UpstreamSection,
    #[serde(default)]
    pub databases: BTreeMap<String, DatabaseUpstreamSection>,
    #[serde(default)]
    pub pool: PoolSection,
    #[serde(default)]
    pub observability: ObserveConfig,
    #[serde(default)]
    pub rest: RestConfig,
}

impl SpectraPgConfig {
    /// Loads configuration from an optional TOML file, `SPECTRA_PG__*` environment variables,
    /// and CLI argument overrides.
    pub fn load(config_path: Option<&str>, cli_args: &[String]) -> Result<Self> {
        let env_vars: Vec<(String, String)> = std::env::vars().collect();
        Self::load_with_env(config_path, cli_args, &env_vars)
    }

    /// Loads configuration using an explicit environment variable slice (for deterministic testing).
    pub fn load_with_env(
        config_path: Option<&str>,
        cli_args: &[String],
        env_vars: &[(String, String)],
    ) -> Result<Self> {
        let mut cfg = Self::default();

        if let Some(path) = config_path {
            if Path::new(path).exists() {
                let raw = std::fs::read_to_string(path)
                    .with_context(|| format!("Failed to read config file {}", path))?;
                cfg = toml::from_str(&raw)
                    .with_context(|| format!("Failed to parse TOML in {}", path))?;
            }
        } else if Path::new("spectra-pg.toml").exists() {
            if let Ok(raw) = std::fs::read_to_string("spectra-pg.toml") {
                if let Ok(parsed) = toml::from_str::<Self>(&raw) {
                    cfg = parsed;
                }
            }
        }

        let env_get = |k: &str| -> Option<&str> {
            env_vars
                .iter()
                .find(|(ek, _)| ek == k)
                .map(|(_, v)| v.as_str())
                .filter(|v| !v.is_empty())
        };

        // Standard 12-factor environment overrides
        if let Some(url) = env_get("SPECTRA_PG__UPSTREAM__URL").or_else(|| env_get("DATABASE_URL")) {
            cfg.upstream.url = url.to_string();
        }
        if let Some(listen) = env_get("SPECTRA_PG__SERVER__LISTEN_ADDR") {
            cfg.server.listen_addr = listen.to_string();
        }
        if let Some(admin) = env_get("SPECTRA_PG__SERVER__ADMIN_ADDR") {
            cfg.server.admin_addr = admin.to_string();
        }
        if let Some(rest) = env_get("SPECTRA_PG__SERVER__REST_ADDR") {
            cfg.server.rest_addr = rest.to_string();
        }

        // Multi-database 12-factor env var: `SPECTRA_PG__DATABASES=db_a=postgresql://...,db_b=postgresql://...`
        if let Some(dbs_csv) = env_get("SPECTRA_PG__DATABASES") {
            for entry in dbs_csv.split(',') {
                let trimmed = entry.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let (name, url) = parse_database_spec(trimmed)?;
                cfg.databases
                    .entry(name)
                    .or_default()
                    .url = url;
            }
        }

        // Per-database 12-factor env vars: `SPECTRA_PG__DATABASES__<NAME>__<FIELD>`
        for (k, v) in env_vars {
            if v.is_empty() {
                continue;
            }
            if let Some(rest) = k.strip_prefix("SPECTRA_PG__DATABASES__") {
                if let Some((raw_name, field)) = rest.rsplit_once("__") {
                    let db_name = raw_name.to_ascii_lowercase();
                    if db_name.is_empty() {
                        continue;
                    }
                    let entry = cfg.databases.entry(db_name).or_default();
                    match field.to_ascii_uppercase().as_str() {
                        "URL" => entry.url = v.clone(),
                        "POOL_SIZE" => {
                            if let Ok(n) = v.parse::<usize>() {
                                entry.pool_size = Some(n);
                            }
                        }
                        "POOL_MODE" => entry.pool_mode = Some(v.clone()),
                        "ALLOWED_USERS" => {
                            let users: Vec<String> = v
                                .split(',')
                                .map(|s| s.trim().to_string())
                                .filter(|s| !s.is_empty())
                                .collect();
                            entry.allowed_users = Some(users);
                        }
                        "DB_SCHEMA" => entry.db_schema = Some(v.clone()),
                        "ANON_ROLE" => entry.anon_role = Some(v.clone()),
                        "JWT_SECRET" => entry.jwt_secret = Some(v.clone()),
                        "MAX_ROWS" => {
                            if let Ok(n) = v.parse::<usize>() {
                                entry.max_rows = Some(n);
                            }
                        }
                        "ENABLE_REST" => {
                            entry.enable_rest = Some(
                                v.eq_ignore_ascii_case("true") || v == "1",
                            );
                        }
                        _ => {}
                    }
                }
            }
        }

        // Zero-config CLI flag overrides (`--upstream`, `--database`, `--listen`, `--admin`, `--rest`, `--pool-size`)
        let mut i = 0;
        while i < cli_args.len() {
            match cli_args[i].as_str() {
                "--upstream" | "-u" if i + 1 < cli_args.len() => {
                    cfg.upstream.url = cli_args[i + 1].clone();
                    i += 2;
                }
                "--database" | "-d" if i + 1 < cli_args.len() => {
                    let (name, url) = parse_database_spec(&cli_args[i + 1])?;
                    cfg.databases.entry(name).or_default().url = url;
                    i += 2;
                }
                "--listen" | "-l" if i + 1 < cli_args.len() => {
                    cfg.server.listen_addr = cli_args[i + 1].clone();
                    i += 2;
                }
                "--admin" if i + 1 < cli_args.len() => {
                    cfg.server.admin_addr = cli_args[i + 1].clone();
                    i += 2;
                }
                "--rest" if i + 1 < cli_args.len() => {
                    cfg.server.rest_addr = cli_args[i + 1].clone();
                    i += 2;
                }
                "--pool-size" if i + 1 < cli_args.len() => {
                    if let Ok(sz) = cli_args[i + 1].parse::<usize>() {
                        cfg.upstream.pool_size = sz;
                    }
                    i += 2;
                }
                "--no-rest" => {
                    cfg.server.enable_rest = false;
                    i += 1;
                }
                _ => {
                    i += 1;
                }
            }
        }

        // Validate strict database naming rules immediately on load
        cfg.validate_databases()?;
        Ok(cfg)
    }

    /// Validates that no wildcard (`"*"`), empty, or admin-colliding database names are configured.
    pub fn validate_databases(&self) -> Result<()> {
        for (name, sec) in &self.databases {
            let trimmed = name.trim();
            if trimmed.is_empty() || trimmed == "*" {
                return Err(anyhow!(
                    "Wildcard or empty database names are not permitted; configure each database explicitly"
                ));
            }
            if self
                .pool
                .admin_databases
                .iter()
                .any(|a| a.eq_ignore_ascii_case(trimmed))
            {
                return Err(anyhow!(
                    "Configured database '{}' collides with pool.admin_databases",
                    trimmed
                ));
            }
            if sec.url.trim().is_empty() {
                return Err(anyhow!(
                    "Configured database '{}' is missing an upstream URL",
                    trimmed
                ));
            }
        }
        Ok(())
    }

    pub fn build_pool_config(&self) -> Result<PoolConfig> {
        let mut pcfg =
            PoolConfig::from_postgres_url(&self.upstream.url, self.upstream.pool_size)?;
        pcfg.pool_mode = if self.pool.mode.eq_ignore_ascii_case("session") {
            PoolMode::Session
        } else {
            PoolMode::Transaction
        };
        pcfg.global_statement_cache = self.pool.global_statement_cache;
        pcfg.max_cached_statements_per_backend = self.pool.max_cached_statements_per_backend;
        pcfg.admin_databases = self.pool.admin_databases.clone();
        Ok(pcfg)
    }

    /// Resolves all explicitly configured databases into isolated `ResolvedDatabaseConfig` entries.
    ///
    /// If `[databases]` is empty, resolves the single `[upstream]` URL under its explicit database name.
    pub fn resolve_databases(&self) -> Result<Vec<ResolvedDatabaseConfig>> {
        self.validate_databases()?;

        if self.databases.is_empty() {
            let pcfg = self.build_pool_config()?;
            let name = pcfg.upstream_database.clone();
            if name.is_empty() || name == "*" {
                return Err(anyhow!(
                    "Upstream URL must specify an explicit database name (wildcards are not permitted)"
                ));
            }
            if self
                .pool
                .admin_databases
                .iter()
                .any(|a| a.eq_ignore_ascii_case(&name))
            {
                return Err(anyhow!(
                    "Upstream database '{}' collides with pool.admin_databases",
                    name
                ));
            }
            return Ok(vec![ResolvedDatabaseConfig {
                name,
                url: self.upstream.url.clone(),
                pool_config: pcfg,
                rest_config: self.rest.clone(),
                enable_rest: self.server.enable_rest,
            }]);
        }

        let mut resolved = Vec::with_capacity(self.databases.len());
        for (name, db_sec) in &self.databases {
            let pool_size = db_sec.pool_size.unwrap_or(self.upstream.pool_size);
            let mut pcfg = PoolConfig::from_postgres_url(&db_sec.url, pool_size)
                .with_context(|| format!("Invalid upstream URL for database '{}'", name))?;
            let mode_str = db_sec.pool_mode.as_deref().unwrap_or(&self.pool.mode);
            pcfg.pool_mode = if mode_str.eq_ignore_ascii_case("session") {
                PoolMode::Session
            } else {
                PoolMode::Transaction
            };
            pcfg.global_statement_cache = self.pool.global_statement_cache;
            pcfg.max_cached_statements_per_backend = self.pool.max_cached_statements_per_backend;
            pcfg.admin_databases = self.pool.admin_databases.clone();
            pcfg.allowed_users = db_sec.allowed_users.clone().unwrap_or_default();

            let rest_config = RestConfig {
                db_schema: db_sec
                    .db_schema
                    .clone()
                    .unwrap_or_else(|| self.rest.db_schema.clone()),
                max_rows: db_sec.max_rows.unwrap_or(self.rest.max_rows),
                anon_role: db_sec
                    .anon_role
                    .clone()
                    .unwrap_or_else(|| self.rest.anon_role.clone()),
                jwt_secret: db_sec
                    .jwt_secret
                    .clone()
                    .unwrap_or_else(|| self.rest.jwt_secret.clone()),
            };
            let enable_rest = db_sec.enable_rest.unwrap_or(self.server.enable_rest);

            resolved.push(ResolvedDatabaseConfig {
                name: name.clone(),
                url: db_sec.url.clone(),
                pool_config: pcfg,
                rest_config,
                enable_rest,
            });
        }
        Ok(resolved)
    }
}

/// Redacts password credentials from a PostgreSQL URL or `<name>=<url>` spec before logging/errors.
fn redact_url_credentials(input: &str) -> String {
    let Some(scheme_pos) = input.find("://") else {
        return input.to_string();
    };
    let after_scheme = &input[scheme_pos + 3..];
    let Some(at_pos) = after_scheme.rfind('@') else {
        return input.to_string();
    };
    let auth = &after_scheme[..at_pos];
    let rest = &after_scheme[at_pos..];
    let redacted_auth = if let Some((user, _)) = auth.split_once(':') {
        format!("{}:[REDACTED]", user)
    } else {
        auth.to_string()
    };
    format!("{}://{}{}", &input[..scheme_pos], redacted_auth, rest)
}

fn parse_database_spec(spec: &str) -> Result<(String, String)> {
    let trimmed = spec.trim();
    if trimmed.starts_with("postgresql://") || trimmed.starts_with("postgres://") {
        let pcfg = PoolConfig::from_postgres_url(trimmed, 1)?;
        if pcfg.upstream_database.is_empty() || pcfg.upstream_database == "*" {
            return Err(anyhow!(
                "Database URL must specify an explicit database name: {}",
                redact_url_credentials(trimmed)
            ));
        }
        return Ok((pcfg.upstream_database, trimmed.to_string()));
    }
    let (name, url) = trimmed.split_once('=').ok_or_else(|| {
        anyhow!(
            "Invalid --database / SPECTRA_PG__DATABASES entry '{}': expected <name>=<postgresql://...> or <postgresql://...>",
            redact_url_credentials(trimmed)
        )
    })?;
    let name = name.trim();
    let url = url.trim();
    if name.is_empty() || name == "*" {
        return Err(anyhow!(
            "Wildcard or empty database names are not permitted: '{}'",
            redact_url_credentials(trimmed)
        ));
    }
    let _ = PoolConfig::from_postgres_url(url, 1)?;
    Ok((name.to_string(), url.to_string()))
}

#[derive(Deserialize)]
struct RegisterOperationPayload {
    trace_id: String,
    operation_name: String,
    #[serde(default = "default_service_name")]
    service: String,
    #[serde(default)]
    scalar_values: Vec<String>,
    /// Target database name (required on routed multi-DB admin endpoint unless `?db=<name>` is passed).
    #[serde(default)]
    database: Option<String>,
}

fn default_service_name() -> String {
    "SpectraGQL".to_string()
}

/// Handles HTTP requests on the `:6433` Built-In Admin UI, Telemetry API, and Prometheus `/metrics` endpoint.
pub async fn handle_admin_request(
    req: Request<hyper::body::Incoming>,
    pool: Arc<TransactionPool>,
    observe: ObservabilityEngine,
    catalog: CatalogCache,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();

    match (method, path.as_str()) {
        (Method::GET, "/") | (Method::GET, "/ui") => Ok(Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "text/html; charset=utf-8")
            .body(Full::new(Bytes::from_static(ADMIN_DASHBOARD_HTML.as_bytes())))
            .unwrap()),

        (Method::GET, "/favicon.svg") | (Method::GET, "/favicon.ico") => Ok(Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "image/svg+xml")
            .header("cache-control", "public, max-age=86400")
            .body(Full::new(Bytes::from_static(FAVICON_SVG.as_bytes())))
            .unwrap()),

        (Method::GET, "/healthz") => {
            let snap = pool.metrics_snapshot();
            let body = serde_json::to_vec(&json!({
                "status": "ok",
                "service": "spectrapg",
                "version": env!("CARGO_PKG_VERSION"),
                "paused": snap.paused,
                "active_backends": snap.active_backends,
                "idle_backends": snap.idle_backends
            }))
            .unwrap_or_default();
            Ok(json_resp(StatusCode::OK, body))
        }

        (Method::GET, "/metrics") => {
            let snap = pool.metrics_snapshot();
            let prom = observe.render_prometheus_metrics(snap.active_backends, snap.idle_backends);
            Ok(Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "text/plain; version=0.0.4")
                .body(Full::new(Bytes::from(prom)))
                .unwrap())
        }

        (Method::GET, "/api/v1/pools") => {
            let snap = pool.metrics_snapshot();
            let body = serde_json::to_vec(&snap).unwrap_or_default();
            Ok(json_resp(StatusCode::OK, body))
        }

        (Method::GET, "/api/v1/diagnostics") => {
            let diag = observe.diagnostics_summary(100);
            let body = serde_json::to_vec(&diag).unwrap_or_default();
            Ok(json_resp(StatusCode::OK, body))
        }

        (Method::GET, "/api/v1/alerts/n-plus-one") => {
            let diag = observe.diagnostics_summary(0);
            let body = serde_json::to_vec(&diag.n_plus_one_alerts).unwrap_or_default();
            Ok(json_resp(StatusCode::OK, body))
        }

        (Method::GET, "/api/v1/alerts/idle-in-tx") => {
            let diag = observe.diagnostics_summary(0);
            let body = serde_json::to_vec(&diag.idle_in_tx_alerts).unwrap_or_default();
            Ok(json_resp(StatusCode::OK, body))
        }

        (Method::GET, "/api/v1/alerts/bloat") => {
            let diag = observe.diagnostics_summary(0);
            let body = serde_json::to_vec(&diag.bloat_alerts).unwrap_or_default();
            Ok(json_resp(StatusCode::OK, body))
        }

        (Method::GET, "/api/v1/errors") => {
            let diag = observe.diagnostics_summary(0);
            let body = serde_json::to_vec(&diag.recent_errors).unwrap_or_default();
            Ok(json_resp(StatusCode::OK, body))
        }

        (Method::GET, "/api/v1/explain-candidates") => {
            let diag = observe.diagnostics_summary(0);
            let body = serde_json::to_vec(&diag.shadow_explain_candidates).unwrap_or_default();
            Ok(json_resp(StatusCode::OK, body))
        }

        (Method::GET, "/api/v1/catalog") => {
            let snap = catalog.snapshot();
            let body = serde_json::to_vec(&*snap).unwrap_or_default();
            Ok(json_resp(StatusCode::OK, body))
        }

        (Method::POST, "/api/v1/correlate/operations") => {
            let body_bytes = match req.into_body().collect().await {
                Ok(c) => c.to_bytes(),
                Err(e) => {
                    return Ok(json_resp(
                        StatusCode::BAD_REQUEST,
                        serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                    ));
                }
            };
            match serde_json::from_slice::<RegisterOperationPayload>(&body_bytes) {
                Ok(payload) => {
                    observe.register_external_operation(
                        payload.trace_id,
                        payload.operation_name,
                        payload.service,
                        payload.scalar_values,
                    );
                    Ok(json_resp(
                        StatusCode::ACCEPTED,
                        serde_json::to_vec(&json!({ "registered": true })).unwrap_or_default(),
                    ))
                }
                Err(e) => Ok(json_resp(
                    StatusCode::BAD_REQUEST,
                    serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                )),
            }
        }

        _ => Ok(json_resp(
            StatusCode::NOT_FOUND,
            serde_json::to_vec(&json!({ "error": "Not found" })).unwrap_or_default(),
        )),
    }
}

fn json_resp(status: StatusCode, body: Vec<u8>) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .header("access-control-allow-origin", "*")
        .body(Full::new(Bytes::from(body)))
        .unwrap()
}

fn extract_query_param(query: Option<&str>, key: &str) -> Option<String> {
    let q = query?;
    for pair in q.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k == key && !v.is_empty() {
                return Some(v.to_string());
            }
        }
    }
    None
}

/// Strict multi-database HTTP handler on `:6433` Admin UI, Telemetry API, and Prometheus `/metrics`.
///
/// Query-data endpoints (`/api/v1/diagnostics`, `/api/v1/alerts/*`, `/api/v1/errors`,
/// `/api/v1/explain-candidates`, `/api/v1/catalog`) strictly require `?db=<name>` with no
/// default/fallback database, guaranteeing zero cross-database telemetry or schema exposure.
pub async fn handle_admin_request_routed(
    req: Request<hyper::body::Incoming>,
    router: Arc<PoolRouter>,
    observe_registry: ObserveRegistry,
    catalog_registry: CatalogRegistry,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let query_db = extract_query_param(req.uri().query(), "db");

    match (method, path.as_str()) {
        (Method::GET, "/") | (Method::GET, "/ui") => Ok(Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "text/html; charset=utf-8")
            .body(Full::new(Bytes::from_static(ADMIN_DASHBOARD_HTML.as_bytes())))
            .unwrap()),

        (Method::GET, "/favicon.svg") | (Method::GET, "/favicon.ico") => Ok(Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "image/svg+xml")
            .header("cache-control", "public, max-age=86400")
            .body(Full::new(Bytes::from_static(FAVICON_SVG.as_bytes())))
            .unwrap()),

        (Method::GET, "/healthz") => {
            let snap = router.metrics_snapshot();
            let dbs: Vec<_> = snap
                .pools
                .iter()
                .map(|p| {
                    json!({
                        "name": p.database,
                        "paused": p.paused,
                        "active_backends": p.active_backends,
                        "idle_backends": p.idle_backends,
                        "active_clients": p.active_clients,
                    })
                })
                .collect();
            let body = serde_json::to_vec(&json!({
                "status": "ok",
                "service": "spectrapg",
                "version": env!("CARGO_PKG_VERSION"),
                "paused": snap.paused,
                "active_backends": snap.active_backends,
                "idle_backends": snap.idle_backends,
                "databases": dbs,
            }))
            .unwrap_or_default();
            Ok(json_resp(StatusCode::OK, body))
        }

        (Method::GET, "/metrics") => {
            let snap = router.metrics_snapshot();
            let pool_stats: Vec<PoolPrometheusStat> = snap
                .pools
                .into_iter()
                .map(|p| PoolPrometheusStat {
                    database: p.database,
                    active_backends: p.active_backends,
                    idle_backends: p.idle_backends,
                    active_clients: p.active_clients,
                    waiting_clients: p.waiting_clients,
                })
                .collect();
            let prom = observe_registry.render_prometheus_metrics_multi(&pool_stats);
            Ok(Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "text/plain; version=0.0.4")
                .body(Full::new(Bytes::from(prom)))
                .unwrap())
        }

        (Method::GET, "/api/v1/pools") => {
            let snap = router.metrics_snapshot();
            let body = serde_json::to_vec(&snap).unwrap_or_default();
            Ok(json_resp(StatusCode::OK, body))
        }

        (Method::GET, "/api/v1/diagnostics")
        | (Method::GET, "/api/v1/alerts/n-plus-one")
        | (Method::GET, "/api/v1/alerts/idle-in-tx")
        | (Method::GET, "/api/v1/alerts/bloat")
        | (Method::GET, "/api/v1/errors")
        | (Method::GET, "/api/v1/explain-candidates") => {
            let Some(db_name) = query_db else {
                return Ok(json_resp(
                    StatusCode::BAD_REQUEST,
                    serde_json::to_vec(&json!({
                        "error": "Explicit ?db=<name> query parameter is required"
                    }))
                    .unwrap_or_default(),
                ));
            };
            let Some(observe) = observe_registry.get(&db_name) else {
                return Ok(json_resp(
                    StatusCode::NOT_FOUND,
                    serde_json::to_vec(&json!({
                        "error": format!("Database '{}' is not configured", db_name)
                    }))
                    .unwrap_or_default(),
                ));
            };
            let body = match path.as_str() {
                "/api/v1/diagnostics" => serde_json::to_vec(&observe.diagnostics_summary(100)),
                "/api/v1/alerts/n-plus-one" => {
                    serde_json::to_vec(&observe.diagnostics_summary(0).n_plus_one_alerts)
                }
                "/api/v1/alerts/idle-in-tx" => {
                    serde_json::to_vec(&observe.diagnostics_summary(0).idle_in_tx_alerts)
                }
                "/api/v1/alerts/bloat" => {
                    serde_json::to_vec(&observe.diagnostics_summary(0).bloat_alerts)
                }
                "/api/v1/errors" => {
                    serde_json::to_vec(&observe.diagnostics_summary(0).recent_errors)
                }
                "/api/v1/explain-candidates" => {
                    serde_json::to_vec(&observe.diagnostics_summary(0).shadow_explain_candidates)
                }
                _ => Ok(Vec::new()),
            }
            .unwrap_or_default();
            Ok(json_resp(StatusCode::OK, body))
        }

        (Method::GET, "/api/v1/catalog") => {
            let Some(db_name) = query_db else {
                return Ok(json_resp(
                    StatusCode::BAD_REQUEST,
                    serde_json::to_vec(&json!({
                        "error": "Explicit ?db=<name> query parameter is required"
                    }))
                    .unwrap_or_default(),
                ));
            };
            let Some(catalog) = catalog_registry.get(&db_name) else {
                return Ok(json_resp(
                    StatusCode::NOT_FOUND,
                    serde_json::to_vec(&json!({
                        "error": format!("Database '{}' is not configured", db_name)
                    }))
                    .unwrap_or_default(),
                ));
            };
            let snap = catalog.snapshot();
            let body = serde_json::to_vec(&*snap).unwrap_or_default();
            Ok(json_resp(StatusCode::OK, body))
        }

        (Method::POST, "/api/v1/correlate/operations") => {
            let body_bytes = match req.into_body().collect().await {
                Ok(c) => c.to_bytes(),
                Err(e) => {
                    return Ok(json_resp(
                        StatusCode::BAD_REQUEST,
                        serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                    ));
                }
            };
            match serde_json::from_slice::<RegisterOperationPayload>(&body_bytes) {
                Ok(payload) => {
                    let target_db = payload.database.filter(|d| !d.is_empty()).or(query_db);
                    let Some(db_name) = target_db else {
                        return Ok(json_resp(
                            StatusCode::BAD_REQUEST,
                            serde_json::to_vec(&json!({
                                "error": "Explicit 'database' field or ?db=<name> query parameter is required"
                            }))
                            .unwrap_or_default(),
                        ));
                    };
                    let Some(observe) = observe_registry.get(&db_name) else {
                        return Ok(json_resp(
                            StatusCode::NOT_FOUND,
                            serde_json::to_vec(&json!({
                                "error": format!("Database '{}' is not configured", db_name)
                            }))
                            .unwrap_or_default(),
                        ));
                    };
                    observe.register_external_operation(
                        payload.trace_id,
                        payload.operation_name,
                        payload.service,
                        payload.scalar_values,
                    );
                    Ok(json_resp(
                        StatusCode::ACCEPTED,
                        serde_json::to_vec(&json!({ "registered": true, "database": db_name }))
                            .unwrap_or_default(),
                    ))
                }
                Err(e) => Ok(json_resp(
                    StatusCode::BAD_REQUEST,
                    serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                )),
            }
        }

        _ => Ok(json_resp(
            StatusCode::NOT_FOUND,
            serde_json::to_vec(&json!({ "error": "Not found" })).unwrap_or_default(),
        )),
    }
}

/// Spawns the PGv3 Wire Listener, Admin API/UI Listener, and optional PostgREST Listener
/// backed by strict per-database isolation (`PoolRouter`, `ObserveRegistry`, `CatalogRegistry`,
/// and per-database `RestDatabaseTarget`s).
pub async fn serve_all_routed(
    wire_listener: TcpListener,
    admin_listener: TcpListener,
    rest_listener: Option<TcpListener>,
    router: Arc<PoolRouter>,
    observe_registry: ObserveRegistry,
    catalog_registry: CatalogRegistry,
    rest_targets: Arc<BTreeMap<String, RestDatabaseTarget>>,
) -> Result<()> {
    // 1. Spawn Admin HTTP Server (:6433)
    let admin_router = router.clone();
    let admin_obs = observe_registry.clone();
    let admin_cat = catalog_registry.clone();
    tokio::spawn(async move {
        loop {
            if let Ok((stream, _)) = admin_listener.accept().await {
                let io = hyper_util::rt::TokioIo::new(stream);
                let r = admin_router.clone();
                let o = admin_obs.clone();
                let c = admin_cat.clone();
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(move |req| {
                        handle_admin_request_routed(req, r.clone(), o.clone(), c.clone())
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, service)
                        .await;
                });
            }
        }
    });

    // 2. Spawn Optional PostgREST HTTP Server (:3000)
    if let Some(r_listener) = rest_listener {
        let targets = rest_targets.clone();
        tokio::spawn(async move {
            loop {
                if let Ok((stream, _)) = r_listener.accept().await {
                    let io = hyper_util::rt::TokioIo::new(stream);
                    let t = targets.clone();
                    tokio::spawn(async move {
                        let service = hyper::service::service_fn(move |req| {
                            handle_rest_request_routed(req, t.clone())
                        });
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(io, service)
                            .await;
                    });
                }
            }
        });
    }

    // 3. Run PGv3 Wire Pooler Listener (:6432)
    loop {
        let (stream, peer) = wire_listener.accept().await?;
        let router_ref = router.clone();
        let peer_str = peer.to_string();
        tokio::spawn(async move {
            if let Err(e) = router_ref.handle_client_stream(stream, peer_str).await {
                log::debug!("Client session ended with error: {}", e);
            }
        });
    }
}

/// Spawns the PGv3 Wire Listener, Admin API/UI Listener, and optional PostgREST Listener.
pub async fn serve_all(
    wire_listener: TcpListener,
    admin_listener: TcpListener,
    rest_listener: Option<TcpListener>,
    pool: Arc<TransactionPool>,
    observe: ObservabilityEngine,
    catalog: CatalogCache,
    rest_cfg: Arc<RestConfig>,
) -> Result<()> {
    // 1. Spawn Admin HTTP Server (:6433)
    let admin_pool = pool.clone();
    let admin_obs = observe.clone();
    let admin_cat = catalog.clone();
    tokio::spawn(async move {
        loop {
            if let Ok((stream, _)) = admin_listener.accept().await {
                let io = hyper_util::rt::TokioIo::new(stream);
                let p = admin_pool.clone();
                let o = admin_obs.clone();
                let c = admin_cat.clone();
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(move |req| {
                        handle_admin_request(req, p.clone(), o.clone(), c.clone())
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, service)
                        .await;
                });
            }
        }
    });

    // 2. Spawn Optional PostgREST HTTP Server (:3000)
    if let Some(r_listener) = rest_listener {
        let rest_pool = pool.clone();
        let rest_cat = catalog.clone();
        let r_cfg = rest_cfg.clone();
        tokio::spawn(async move {
            loop {
                if let Ok((stream, _)) = r_listener.accept().await {
                    let io = hyper_util::rt::TokioIo::new(stream);
                    let p = rest_pool.clone();
                    let c = rest_cat.clone();
                    let cfg = r_cfg.clone();
                    tokio::spawn(async move {
                        let service = hyper::service::service_fn(move |req| {
                            handle_rest_request(req, p.clone(), c.clone(), cfg.clone())
                        });
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(io, service)
                            .await;
                    });
                }
            }
        });
    }

    // 3. Run PGv3 Wire Pooler Listener (:6432)
    loop {
        let (stream, peer) = wire_listener.accept().await?;
        let pool_ref = pool.clone();
        let peer_str = peer.to_string();
        tokio::spawn(async move {
            if let Err(e) = pool_ref.handle_client_stream(stream, peer_str).await {
                log::debug!("Client session ended with error: {}", e);
            }
        });
    }
}

pub const FAVICON_SVG: &str = include_str!("../../../assets/favicon.svg");

const ADMIN_DASHBOARD_HTML: &str = r##"<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <title>SpectraPG — Standalone Wire Pooler & Observability Console</title>
  <link rel="icon" type="image/svg+xml" href="/favicon.svg" />
  <link rel="alternate icon" href="/favicon.ico" />
  <style>
    :root { --bg: #0b0f19; --card: #131b2e; --border: #23304d; --text: #e2e8f0; --muted: #94a3b8; --accent: #2E7DFF; --cyan: #00F0FF; --warn: #f59e0b; --err: #ef4444; --ok: #10b981; }
    body { font-family: system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); margin: 0; padding: 24px; }
    header { display: flex; align-items: center; justify-content: space-between; gap: 16px; padding-bottom: 18px; border-bottom: 1px solid var(--border); margin-bottom: 24px; flex-wrap: wrap; }
    .logo-area { display: flex; align-items: center; gap: 12px; }
    .subtitle { color: var(--muted); font-size: 13px; margin-top: 4px; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 16px; margin-bottom: 24px; }
    .stat { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 16px; }
    .stat-label { color: var(--muted); font-size: 12px; text-transform: uppercase; letter-spacing: 0.05em; }
    .stat-val { font-size: 26px; font-weight: 700; margin-top: 6px; color: var(--accent); }
    .panel { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 18px; margin-bottom: 20px; }
    .panel h2 { margin: 0 0 12px 0; font-size: 16px; }
    table { width: 100%; border-collapse: collapse; font-size: 13px; }
    th, td { text-align: left; padding: 8px 10px; border-bottom: 1px solid var(--border); font-family: ui-monospace, monospace; }
    th { color: var(--muted); font-family: system-ui, sans-serif; }
    .badge { padding: 2px 8px; border-radius: 999px; font-size: 11px; font-weight: 600; }
    .badge-warn { background: rgba(245,158,11,0.18); color: var(--warn); }
    .badge-ok { background: rgba(16,185,129,0.18); color: var(--ok); }
  </style>
</head>
<body>
  <header>
    <div>
      <div class="logo-area">
        <div style="width: 44px; height: 44px; display: flex; align-items: center; justify-content: center; background: radial-gradient(circle, rgba(46, 125, 255, 0.20) 0%, rgba(15, 23, 42, 0.95) 75%); border: 1px solid rgba(46, 125, 255, 0.45); border-radius: 10px; box-shadow: 0 0 12px rgba(46, 125, 255, 0.25), inset 0 0 8px rgba(46, 125, 255, 0.15); flex-shrink: 0; padding: 2px;">
          <svg viewBox="0 0 1024 1024" width="34" height="34" style="filter: drop-shadow(0 0 6px rgba(46, 125, 255, 0.5));">
            <g transform="translate(0, 62)">
              <g fill="#FFFFFF">
                <polygon points="505,175 280,295 280,335 505,455" />
                <polygon points="519,175 744,295 744,335 519,455" />
              </g>
              <g fill="#00F0FF">
                <polygon points="280,365 505,485 505,585 280,465" />
                <polygon points="744,365 519,485 519,585 744,465" />
              </g>
              <g fill="#2E7DFF">
                <polygon points="280,495 505,615 505,725 280,605" />
                <polygon points="744,495 519,615 519,725 744,605" />
              </g>
            </g>
          </svg>
        </div>
        <div style="display: flex; align-items: center; font-size: 1.25rem; font-weight: 800; letter-spacing: 0.05em; font-family: system-ui, -apple-system, sans-serif;">
          <span style="color: #ffffff;">SPECTRA</span><span style="color: #2E7DFF; margin-left: 2px;">PG</span>
        </div>
        <span class="badge badge-ok">Standalone Wire Pooler + Tap</span>
      </div>
      <div class="subtitle">100% PgBouncer-Compatible Transaction Pooler, Global Prepared Statement Cache (SPECTRA_P_*), N+1 Detector &amp; PostgREST Engine</div>
    </div>
  </header>
  <div class="grid" id="stats"></div>
  <div class="panel">
    <div style="display:flex;align-items:center;justify-content:space-between;gap:12px;margin-bottom:12px;flex-wrap:wrap;">
      <h2 style="margin:0;">Isolated Database Pools</h2>
      <label style="font-size:13px;color:var(--muted);">
        Inspect Database:
        <select id="db-select" style="background:var(--bg);color:var(--text);border:1px solid var(--border);border-radius:6px;padding:4px 10px;margin-left:6px;font-family:ui-monospace,monospace;"></select>
      </label>
    </div>
    <table id="pools-table"><thead><tr><th>Database</th><th>Mode</th><th>Active / Idle / Max Backends</th><th>Active / Waiting Clients</th><th>Queries</th><th>Cache Hits</th><th>Status</th></tr></thead><tbody></tbody></table>
  </div>
  <div class="panel">
    <h2>Active N+1 Query Burst Alerts <span id="n1-db-label" style="color:var(--muted);font-weight:400;font-size:13px;"></span></h2>
    <table id="n1-table"><thead><tr><th>App</th><th>Statement Hash</th><th>Executions</th><th>Total Time</th><th>SQL & Recommendation</th></tr></thead><tbody></tbody></table>
  </div>
  <div class="panel">
    <h2>Live PGv3 Wire Query Waterfall <span id="q-db-label" style="color:var(--muted);font-weight:400;font-size:13px;"></span></h2>
    <table id="q-table"><thead><tr><th>ID</th><th>DB</th><th>App</th><th>Hash</th><th>Cache</th><th>Duration</th><th>Rows</th><th>Correlation</th><th>SQL</th></tr></thead><tbody></tbody></table>
  </div>
  <script>
    function esc(s) {
      return String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
    }
    let selectedDb = null;
    document.getElementById('db-select').addEventListener('change', (e) => {
      selectedDb = e.target.value;
      refresh();
    });
    async function refresh() {
      const pools = await fetch('/api/v1/pools').then(r => r.json());
      const poolList = Array.isArray(pools.pools) ? pools.pools : [pools];
      const sel = document.getElementById('db-select');
      const dbNames = poolList.map(p => p.database).filter(Boolean);
      if (!selectedDb || !dbNames.includes(selectedDb)) {
        selectedDb = dbNames[0] || '';
      }
      if (sel.options.length !== dbNames.length || Array.from(sel.options).some((o, i) => o.value !== dbNames[i])) {
        sel.innerHTML = dbNames.map(n => `<option value="${esc(n)}" ${n === selectedDb ? 'selected' : ''}>${esc(n)}</option>`).join('');
      }
      document.querySelector('#pools-table tbody').innerHTML = poolList.map(p => `
        <tr><td>${esc(p.database)}</td><td>${esc(p.pool_mode)}</td><td>${Number(p.active_backends) || 0} / ${Number(p.idle_backends) || 0} / ${Number(p.max_pool_size) || 0}</td><td>${Number(p.active_clients) || 0} / ${Number(p.waiting_clients) || 0}</td><td>${Number(p.total_queries) || 0}</td><td>${Number(p.total_statement_cache_hits) || 0}</td><td>${p.paused ? '<span class="badge badge-warn">PAUSED</span>' : '<span class="badge badge-ok">ACTIVE</span>'}</td></tr>
      `).join('');

      const diagUrl = selectedDb ? `/api/v1/diagnostics?db=${encodeURIComponent(selectedDb)}` : '/api/v1/diagnostics';
      const diag = await fetch(diagUrl).then(r => r.json());
      document.getElementById('n1-db-label').textContent = selectedDb ? `[${selectedDb}]` : '';
      document.getElementById('q-db-label').textContent = selectedDb ? `[${selectedDb}]` : '';
      const safeDb = esc(selectedDb || '-');
      document.getElementById('stats').innerHTML = `
        <div class="stat"><div class="stat-label">Active / Idle Backends</div><div class="stat-val">${Number(pools.active_backends) || 0} / ${Number(pools.idle_backends) || 0}</div></div>
        <div class="stat"><div class="stat-label">DB Queries (${safeDb})</div><div class="stat-val">${Number(diag.total_queries) || 0}</div></div>
        <div class="stat"><div class="stat-label">Stmt Cache Hits (${safeDb})</div><div class="stat-val">${Number(diag.statement_cache_hits) || 0}</div></div>
        <div class="stat"><div class="stat-label">N+1 Burst Alerts (${safeDb})</div><div class="stat-val" style="color:#f59e0b">${(diag.n_plus_one_alerts || []).length}</div></div>
      `;
      document.querySelector('#n1-table tbody').innerHTML = (diag.n_plus_one_alerts || []).map(a => `
        <tr><td>${esc(a.application_name)}</td><td>${esc(a.statement_hash)}</td><td><span class="badge badge-warn">${Number(a.execution_count) || 0}x</span></td><td>${Number(a.total_duration_us) || 0}µs</td><td><div>${esc(a.sql_template)}</div><div style="color:#38bdf8;margin-top:4px">${esc(a.recommendation)}</div></td></tr>
      `).join('') || '<tr><td colspan="5" style="color:#94a3b8">No N+1 query bursts detected.</td></tr>';
      document.querySelector('#q-table tbody').innerHTML = (diag.recent_queries || []).slice(0, 25).map(q => `
        <tr><td>#${Number(q.id) || 0}</td><td>${esc(q.database)}</td><td>${esc(q.application_name)}</td><td>${esc(q.statement_hash)}</td><td>${q.cache_hit ? '<span class="badge badge-ok">HIT</span>' : 'MISS'}</td><td>${Number(q.duration_us) || 0}µs</td><td>${Number(q.rows_returned) || 0}</td><td>${q.correlation ? esc(q.correlation.operation_name) : '-'}</td><td>${esc(q.reconstructed_sql || q.sql)}</td></tr>
      `).join('');
    }
    refresh();
    setInterval(refresh, 1500);
  </script>
</body>
</html>
"##;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_strict_multi_database_config_env_and_cli() {
        let env = vec![
            (
                "SPECTRA_PG__DATABASES__DB_ALPHA__URL".to_string(),
                "postgresql://user_a:pass_a@10.0.0.1:5432/db_alpha".to_string(),
            ),
            (
                "SPECTRA_PG__DATABASES__DB_ALPHA__POOL_SIZE".to_string(),
                "12".to_string(),
            ),
            (
                "SPECTRA_PG__DATABASES__DB_ALPHA__ALLOWED_USERS".to_string(),
                "user_a, svc_a".to_string(),
            ),
            (
                "SPECTRA_PG__DATABASES__DB_ALPHA__JWT_SECRET".to_string(),
                "secret-alpha".to_string(),
            ),
            (
                "SPECTRA_PG__DATABASES__DB_ALPHA__ENABLE_REST".to_string(),
                "true".to_string(),
            ),
            (
                "SPECTRA_PG__DATABASES__DB_BETA__URL".to_string(),
                "postgresql://user_b:pass_b@10.0.0.1:5432/db_beta".to_string(),
            ),
            (
                "SPECTRA_PG__DATABASES__DB_BETA__ENABLE_REST".to_string(),
                "false".to_string(),
            ),
        ];
        let cli = vec![
            "--database".to_string(),
            "db_gamma=postgresql://user_c:pass_c@10.0.0.2:5432/db_gamma".to_string(),
        ];

        let cfg = SpectraPgConfig::load_with_env(Some("/nonexistent.toml"), &cli, &env).unwrap();
        let resolved = cfg.resolve_databases().unwrap();
        assert_eq!(resolved.len(), 3);

        let alpha = resolved.iter().find(|d| d.name == "db_alpha").unwrap();
        assert_eq!(alpha.pool_config.pool_size, 12);
        assert_eq!(alpha.pool_config.allowed_users, vec!["user_a", "svc_a"]);
        assert_eq!(alpha.rest_config.jwt_secret, "secret-alpha");
        assert!(alpha.enable_rest);

        let beta = resolved.iter().find(|d| d.name == "db_beta").unwrap();
        assert!(!beta.enable_rest);
        assert_eq!(beta.rest_config.jwt_secret, "");

        let gamma = resolved.iter().find(|d| d.name == "db_gamma").unwrap();
        assert_eq!(gamma.pool_config.upstream_addr, "10.0.0.2:5432");
    }

    #[test]
    fn test_rejects_wildcard_and_admin_colliding_database_names() {
        let wildcard_toml = r#"
[databases."*"]
url = "postgresql://postgres:postgres@127.0.0.1:5432/postgres"
"#;
        let cfg: SpectraPgConfig = toml::from_str(wildcard_toml).unwrap();
        assert!(cfg.validate_databases().is_err());

        let admin_collision_toml = r#"
[databases.spectrapg]
url = "postgresql://postgres:postgres@127.0.0.1:5432/spectrapg"
"#;
        let cfg2: SpectraPgConfig = toml::from_str(admin_collision_toml).unwrap();
        assert!(cfg2.validate_databases().is_err());

        let cli_wildcard = vec![
            "-d".to_string(),
            "*=postgresql://postgres:super_secret_pw@127.0.0.1:5432/postgres".to_string(),
        ];
        let err = SpectraPgConfig::load_with_env(Some("/nonexistent.toml"), &cli_wildcard, &[])
            .unwrap_err();
        let err_msg = err.to_string();
        assert!(!err_msg.contains("super_secret_pw"));
        assert!(err_msg.contains("[REDACTED]"));
    }

    #[test]
    fn test_debug_redacts_secrets() {
        let pcfg = PoolConfig::from_postgres_url(
            "postgresql://app:top_secret_db_pw@127.0.0.1:5432/mydb",
            4,
        )
        .unwrap();
        let pcfg_dbg = format!("{:?}", pcfg);
        assert!(!pcfg_dbg.contains("top_secret_db_pw"));
        assert!(pcfg_dbg.contains("[REDACTED]"));

        let rcfg = RestConfig {
            jwt_secret: "top_secret_jwt_key".to_string(),
            ..Default::default()
        };
        let rcfg_dbg = format!("{:?}", rcfg);
        assert!(!rcfg_dbg.contains("top_secret_jwt_key"));
        assert!(rcfg_dbg.contains("[REDACTED]"));
    }
}
