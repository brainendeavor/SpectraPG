pub mod admin_ui;
pub mod error_codes;

use anyhow::{Context, Result, anyhow};
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use serde::{Deserialize, Serialize};
use serde_json::json;
use spectrapg_catalog::{CatalogCache, CatalogRegistry};
use spectrapg_ha::{HaConfig, HaMode};
use spectrapg_observe::{
    LogSinkFilter, LogSinkMode, ObservabilityEngine, ObserveConfig, ObserveRegistry,
    ParamCaptureMode, PoolPrometheusStat, QueryCaptureMode, QueryFilter,
};
use spectrapg_pool::{AdminQueryOptions, PoolConfig, PoolMode, PoolRouter, TransactionPool};
use spectrapg_rest::{
    RestConfig, RestDatabaseTarget, handle_rest_request, handle_rest_request_routed,
};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use tokio::net::TcpListener;

pub use admin_ui::FAVICON_SVG;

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
    #[serde(default)]
    pub ha: Option<HaConfig>,
}

impl Default for UpstreamSection {
    fn default() -> Self {
        Self {
            url: "postgresql://postgres:postgres@127.0.0.1:5432/postgres".to_string(),
            pool_size: 20,
            min_idle: 2,
            connect_timeout_ms: 5000,
            idle_timeout_secs: 300,
            ha: None,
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
    #[serde(default)]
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
    #[serde(default)]
    pub ha: Option<HaConfig>,
}

/// Fully resolved, isolated configuration for a single configured database.
#[derive(Debug, Clone)]
pub struct ResolvedDatabaseConfig {
    pub name: String,
    pub url: String,
    pub min_idle: usize,
    pub pool_config: PoolConfig,
    pub rest_config: RestConfig,
    pub enable_rest: bool,
    pub ha_config: Option<HaConfig>,
}

fn default_true() -> bool {
    true
}

fn default_max_query_rows() -> usize {
    500
}

fn default_query_timeout_ms() -> u64 {
    5_000
}

/// Configuration for the `:6433` Admin API, quarantined embedded UI leaf, and safe SQL Runner.
#[derive(Clone, Serialize, Deserialize)]
pub struct AdminSection {
    #[serde(default = "default_true")]
    pub enable_ui: bool,
    #[serde(default = "default_true")]
    pub enable_sql_runner: bool,
    #[serde(default)]
    pub allow_write_queries: bool,
    #[serde(default = "default_max_query_rows")]
    pub max_query_rows: usize,
    #[serde(default = "default_query_timeout_ms")]
    pub query_timeout_ms: u64,
    #[serde(default)]
    pub admin_token: String,
    /// Explicit CORS origin allowlist for `:6433` Admin API responses (empty = same-origin only).
    #[serde(default)]
    pub cors_allowed_origins: Vec<String>,
    /// When true and `admin_token` is set, Prometheus `/metrics` also requires authentication.
    #[serde(default)]
    pub require_auth_for_metrics: bool,
}

impl Default for AdminSection {
    fn default() -> Self {
        Self {
            enable_ui: true,
            enable_sql_runner: true,
            allow_write_queries: false,
            max_query_rows: 500,
            query_timeout_ms: 5_000,
            admin_token: String::new(),
            cors_allowed_origins: Vec::new(),
            require_auth_for_metrics: false,
        }
    }
}

impl std::fmt::Debug for AdminSection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdminSection")
            .field("enable_ui", &self.enable_ui)
            .field("enable_sql_runner", &self.enable_sql_runner)
            .field("allow_write_queries", &self.allow_write_queries)
            .field("max_query_rows", &self.max_query_rows)
            .field("query_timeout_ms", &self.query_timeout_ms)
            .field("cors_allowed_origins", &self.cors_allowed_origins)
            .field("require_auth_for_metrics", &self.require_auth_for_metrics)
            .field(
                "admin_token",
                &if self.admin_token.is_empty() {
                    ""
                } else {
                    "[REDACTED]"
                },
            )
            .finish()
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SpectraPgConfig {
    #[serde(default)]
    pub server: ServerSection,
    #[serde(default)]
    pub admin: AdminSection,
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
                let raw = std::fs::read_to_string(path).with_context(|| {
                    error_codes::PG_CFG_0005.format_cli(format!("Failed to read config file {}", path))
                })?;
                cfg = toml::from_str(&raw).with_context(|| {
                    error_codes::PG_CFG_0005.format_cli(format!("Failed to parse TOML in {}", path))
                })?;
            }
        } else if Path::new("spectra-pg.toml").exists() {
            let raw = std::fs::read_to_string("spectra-pg.toml").with_context(|| {
                error_codes::PG_CFG_0005.format_cli("Failed to read spectra-pg.toml")
            })?;
            cfg = toml::from_str::<Self>(&raw).with_context(|| {
                error_codes::PG_CFG_0005.format_cli("Failed to parse TOML in spectra-pg.toml")
            })?;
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
        if let Some(tok) = env_get("SPECTRA_PG_ADMIN_TOKEN")
            .or_else(|| env_get("SPECTRA_PG__ADMIN__ADMIN_TOKEN"))
        {
            cfg.admin.admin_token = tok.to_string();
        }
        if let Some(v) = env_get("SPECTRA_PG__ADMIN__ENABLE_UI") {
            cfg.admin.enable_ui = v.eq_ignore_ascii_case("true") || v == "1";
        }
        if let Some(v) = env_get("SPECTRA_PG__ADMIN__ENABLE_SQL_RUNNER") {
            cfg.admin.enable_sql_runner = v.eq_ignore_ascii_case("true") || v == "1";
        }
        if let Some(v) = env_get("SPECTRA_PG__ADMIN__ALLOW_WRITE_QUERIES") {
            cfg.admin.allow_write_queries = v.eq_ignore_ascii_case("true") || v == "1";
        }
        if let Some(v) = env_get("SPECTRA_PG__ADMIN__CORS_ALLOWED_ORIGINS") {
            cfg.admin.cors_allowed_origins = v
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
        }
        if let Some(v) = env_get("SPECTRA_PG__ADMIN__REQUIRE_AUTH_FOR_METRICS") {
            cfg.admin.require_auth_for_metrics = v.eq_ignore_ascii_case("true") || v == "1";
        }

        // 12-factor observability & query logging overrides
        if let Some(v) = env_get("SPECTRA_PG__OBSERVABILITY__RING_BUFFER_CAPACITY") {
            if let Ok(n) = v.parse::<usize>() {
                cfg.observability.ring_buffer_capacity = n;
            }
        }
        if let Some(v) = env_get("SPECTRA_PG__OBSERVABILITY__MAX_BUFFER_BYTES") {
            if let Ok(n) = v.parse::<usize>() {
                cfg.observability.max_buffer_bytes = n;
            }
        }
        if let Some(v) = env_get("SPECTRA_PG__OBSERVABILITY__MAX_SQL_BYTES") {
            if let Ok(n) = v.parse::<usize>() {
                cfg.observability.max_sql_bytes = n;
            }
        }
        if let Some(v) = env_get("SPECTRA_PG__OBSERVABILITY__MAX_PARAM_BYTES") {
            if let Ok(n) = v.parse::<usize>() {
                cfg.observability.max_param_bytes = n;
            }
        }
        if let Some(v) = env_get("SPECTRA_PG__OBSERVABILITY__MAX_PARAMS_PER_QUERY") {
            if let Ok(n) = v.parse::<usize>() {
                cfg.observability.max_params_per_query = n;
            }
        }
        if let Some(v) = env_get("SPECTRA_PG__OBSERVABILITY__RETENTION_SECS") {
            if let Ok(n) = v.parse::<u64>() {
                cfg.observability.retention_secs = n;
            }
        }
        if let Some(v) = env_get("SPECTRA_PG__OBSERVABILITY__CAPTURE_MODE") {
            if let Some(mode) = QueryCaptureMode::from_str_lossy(v) {
                cfg.observability.capture_mode = mode;
            }
        }
        if let Some(v) = env_get("SPECTRA_PG__OBSERVABILITY__SAMPLE_RATE") {
            if let Ok(r) = v.parse::<f64>() {
                cfg.observability.sample_rate = r.clamp(0.0, 1.0);
            }
        }
        if let Some(v) = env_get("SPECTRA_PG__OBSERVABILITY__PARAM_CAPTURE_MODE") {
            if let Some(mode) = ParamCaptureMode::from_str_lossy(v) {
                cfg.observability.param_capture_mode = mode;
            }
        }
        if let Some(v) = env_get("SPECTRA_PG__OBSERVABILITY__MAX_PARAM_CAPTURE_MODE") {
            if let Some(mode) = ParamCaptureMode::from_str_lossy(v) {
                cfg.observability.max_param_capture_mode = mode;
            }
        }
        if let Some(v) = env_get("SPECTRA_PG__OBSERVABILITY__SLOW_QUERY_MS") {
            if let Ok(ms) = v.parse::<u64>() {
                cfg.observability.slow_query_ms = ms;
            }
        }
        if let Some(v) = env_get("SPECTRA_PG__OBSERVABILITY__CORRELATION_TTL_MS") {
            if let Ok(ms) = v.parse::<u64>() {
                cfg.observability.correlation_ttl_ms = ms;
            }
        }
        if let Some(v) = env_get("SPECTRA_PG__OBSERVABILITY__IGNORE_SQL_PREFIXES") {
            if v.eq_ignore_ascii_case("none") {
                cfg.observability.ignore_sql_prefixes.clear();
            } else {
                cfg.observability.ignore_sql_prefixes = v
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
            }
        }
        if let Some(v) = env_get("SPECTRA_PG__OBSERVABILITY__LOG_SINK__MODE") {
            if let Some(mode) = LogSinkMode::from_str_lossy(v) {
                cfg.observability.log_sink.mode = mode;
            }
        }
        if let Some(v) = env_get("SPECTRA_PG__OBSERVABILITY__LOG_SINK__FILTER") {
            if let Some(filter) = LogSinkFilter::from_str_lossy(v) {
                cfg.observability.log_sink.filter = filter;
            }
        }
        if let Some(v) = env_get("SPECTRA_PG__OBSERVABILITY__LOG_SINK__FILE_PATH") {
            cfg.observability.log_sink.file_path = v.to_string();
        }
        if let Some(v) = env_get("SPECTRA_PG__OBSERVABILITY__LOG_SINK__MAX_FILE_BYTES") {
            if let Ok(n) = v.parse::<u64>() {
                cfg.observability.log_sink.max_file_bytes = n;
            }
        }
        if let Some(v) = env_get("SPECTRA_PG__OBSERVABILITY__LOG_SINK__MAX_FILES") {
            if let Ok(n) = v.parse::<usize>() {
                cfg.observability.log_sink.max_files = n;
            }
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

        // Per-database & upstream HA 12-factor env vars:
        // `SPECTRA_PG__UPSTREAM__HA__<FIELD>` and `SPECTRA_PG__DATABASES__<NAME>__HA__<FIELD>`
        for (k, v) in env_vars {
            if v.is_empty() {
                continue;
            }
            if let Some(ha_field) = k.strip_prefix("SPECTRA_PG__UPSTREAM__HA__") {
                let ha = cfg.upstream.ha.get_or_insert_with(HaConfig::default);
                apply_ha_env_field(ha, ha_field, v);
                continue;
            }
            if let Some(rest) = k.strip_prefix("SPECTRA_PG__DATABASES__") {
                if let Some((raw_name, ha_field)) = rest.split_once("__HA__") {
                    let db_name = raw_name.to_ascii_lowercase();
                    if db_name.is_empty() {
                        continue;
                    }
                    let entry = cfg.databases.entry(db_name).or_default();
                    let ha = entry.ha.get_or_insert_with(HaConfig::default);
                    apply_ha_env_field(ha, ha_field, v);
                    continue;
                }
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
                return Err(anyhow!(error_codes::PG_CFG_0003.format_cli(
                    "Wildcard or empty database names are not permitted; configure each database explicitly"
                )));
            }
            if self
                .pool
                .admin_databases
                .iter()
                .any(|a| a.eq_ignore_ascii_case(trimmed))
            {
                return Err(anyhow!(error_codes::PG_CFG_0003.format_cli(format!(
                    "Configured database '{}' collides with pool.admin_databases",
                    trimmed
                ))));
            }
            let ha_enabled = sec.ha.as_ref().map(|h| h.is_enabled()).unwrap_or(false);
            if let Some(ref ha) = sec.ha {
                ha.validate(trimmed)?;
            }
            if sec.url.trim().is_empty() && !ha_enabled {
                return Err(anyhow!(error_codes::PG_CFG_0002.format_cli(format!(
                    "Configured database '{}' is missing an upstream URL",
                    trimmed
                ))));
            }
        }
        if let Some(ref ha) = self.upstream.ha {
            ha.validate("upstream")?;
        }
        Ok(())
    }

    pub fn build_pool_config(&self) -> Result<PoolConfig> {
        let effective_url = if let Some(ref ha) = self.upstream.ha {
            if ha.is_enabled() {
                ha.upstreams
                    .first()
                    .map(String::as_str)
                    .unwrap_or(self.upstream.url.as_str())
            } else {
                self.upstream.url.as_str()
            }
        } else {
            self.upstream.url.as_str()
        };
        let mut pcfg = PoolConfig::from_postgres_url(effective_url, self.upstream.pool_size)
            .with_context(|| {
                error_codes::PG_CFG_0002.format_cli("Invalid upstream PostgreSQL URL")
            })?;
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
                return Err(anyhow!(error_codes::PG_CFG_0003.format_cli(
                    "Upstream URL must specify an explicit database name (wildcards are not permitted)"
                )));
            }
            if self
                .pool
                .admin_databases
                .iter()
                .any(|a| a.eq_ignore_ascii_case(&name))
            {
                return Err(anyhow!(error_codes::PG_CFG_0003.format_cli(format!(
                    "Upstream database '{}' collides with pool.admin_databases",
                    name
                ))));
            }
            let effective_ha = self.upstream.ha.clone().filter(|h| h.is_enabled());
            let effective_url = effective_ha
                .as_ref()
                .and_then(|h| h.upstreams.first().cloned())
                .unwrap_or_else(|| self.upstream.url.clone());
            return Ok(vec![ResolvedDatabaseConfig {
                name,
                url: effective_url,
                min_idle: self.upstream.min_idle,
                pool_config: pcfg,
                rest_config: self.rest.clone(),
                enable_rest: self.server.enable_rest,
                ha_config: effective_ha,
            }]);
        }

        let mut resolved = Vec::with_capacity(self.databases.len());
        for (name, db_sec) in &self.databases {
            let effective_ha = db_sec.ha.clone().filter(|h| h.is_enabled());
            let effective_url = if !db_sec.url.trim().is_empty() {
                db_sec.url.clone()
            } else {
                effective_ha
                    .as_ref()
                    .and_then(|h| h.upstreams.first().cloned())
                    .unwrap_or_default()
            };
            let pool_size = db_sec.pool_size.unwrap_or(self.upstream.pool_size);
            let mut pcfg = PoolConfig::from_postgres_url(&effective_url, pool_size)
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
                url: effective_url,
                min_idle: db_sec.min_idle.unwrap_or(self.upstream.min_idle),
                pool_config: pcfg,
                rest_config,
                enable_rest,
                ha_config: effective_ha,
            });
        }
        Ok(resolved)
    }
}

fn apply_ha_env_field(ha: &mut HaConfig, field: &str, v: &str) {
    match field.to_ascii_uppercase().as_str() {
        "MODE" => {
            if let Some(m) = HaMode::from_str_lossy(v) {
                ha.mode = m;
            }
        }
        "UPSTREAMS" => {
            ha.upstreams = v
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
        }
        "PATRONI_ENDPOINTS" | "HTTP_ENDPOINTS" => {
            ha.patroni_endpoints = v
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
        }
        "PATRONI_AUTH_HEADER" | "HTTP_AUTH_HEADER" => {
            ha.patroni_auth_header = v.to_string();
        }
        "HTTP_PRIMARY_PATH" => {
            ha.http_primary_path = v.to_string();
        }
        "HTTP_REPLICA_PATH" => {
            ha.http_replica_path = v.to_string();
        }
        "HTTP_REPLICA_LAG_QUERY_PARAM" => {
            ha.http_replica_lag_query_param = if v.eq_ignore_ascii_case("none") {
                None
            } else {
                Some(v.to_string())
            };
        }
        "PROBE_INTERVAL_MS" => {
            if let Ok(n) = v.parse::<u64>() {
                ha.probe_interval_ms = n;
            }
        }
        "PROBE_TIMEOUT_MS" => {
            if let Ok(n) = v.parse::<u64>() {
                ha.probe_timeout_ms = n;
            }
        }
        "FAILOVER_HOLD_TIMEOUT_MS" => {
            if let Ok(n) = v.parse::<u64>() {
                ha.failover_hold_timeout_ms = n;
            }
        }
        "UNHEALTHY_THRESHOLD" => {
            if let Ok(n) = v.parse::<u32>() {
                ha.unhealthy_threshold = n;
            }
        }
        "READ_REPLICA_ROUTING" => {
            ha.read_replica_routing = v.eq_ignore_ascii_case("true") || v == "1";
        }
        "MAX_REPLICA_LAG_BYTES" => {
            if let Ok(n) = v.parse::<u64>() {
                ha.max_replica_lag_bytes = n;
            }
        }
        _ => {}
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

#[derive(Deserialize)]
struct RegisterOperationBatchPayload {
    #[serde(default)]
    database: Option<String>,
    operations: Vec<RegisterOperationPayload>,
}

fn default_service_name() -> String {
    "SpectraGQL".to_string()
}

#[derive(Deserialize)]
struct AdminSqlRequest {
    sql: String,
    #[serde(default)]
    read_only: Option<bool>,
    #[serde(default)]
    max_rows: Option<usize>,
    #[serde(default)]
    timeout_ms: Option<u64>,
    #[serde(default)]
    database: Option<String>,
}

#[derive(Deserialize)]
struct UpdateCaptureModeRequest {
    capture_mode: String,
    #[serde(default)]
    duration_secs: Option<u64>,
    #[serde(default)]
    database: Option<String>,
}

#[derive(Deserialize)]
struct UpdateParamCaptureModeRequest {
    param_capture_mode: String,
    #[serde(default)]
    duration_secs: Option<u64>,
    #[serde(default)]
    database: Option<String>,
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn is_loopback_bind_from_env() -> bool {
    let addr = std::env::var("SPECTRA_PG__SERVER__ADMIN_LISTEN")
        .or_else(|_| std::env::var("SPECTRA_PG_ADMIN_LISTEN"))
        .unwrap_or_else(|_| "127.0.0.1:6433".to_string());
    let trimmed = addr.trim();
    trimmed.starts_with("127.")
        || trimmed.starts_with("localhost:")
        || trimmed.eq_ignore_ascii_case("localhost")
        || trimmed.starts_with("[::1]")
        || trimmed == "::1"
}

fn verify_admin_token(req: &Request<hyper::body::Incoming>, expected: &str) -> bool {
    if expected.is_empty() {
        return is_loopback_bind_from_env();
    }
    let provided = req
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer ").or_else(|| s.strip_prefix("bearer ")))
        .or_else(|| req.headers().get("x-admin-token").and_then(|v| v.to_str().ok()))
        .or_else(|| {
            req.headers()
                .get("x-spectra-admin-token")
                .and_then(|v| v.to_str().ok())
        });
    match provided {
        Some(tok) => constant_time_eq(tok.as_bytes(), expected.as_bytes()),
        None => false,
    }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let h1 = (bytes[i + 1] as char).to_digit(16);
                let h2 = (bytes[i + 2] as char).to_digit(16);
                if let (Some(a), Some(b)) = (h1, h2) {
                    out.push(((a << 4) | b) as u8);
                    i += 3;
                } else {
                    out.push(b'%');
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).to_string()
}

fn parse_bool_param(val: &str) -> Option<bool> {
    if val.eq_ignore_ascii_case("true") || val == "1" {
        Some(true)
    } else if val.eq_ignore_ascii_case("false") || val == "0" {
        Some(false)
    } else {
        None
    }
}

fn parse_query_filter(query: Option<&str>) -> QueryFilter {
    let mut f = QueryFilter::default();
    let Some(q) = query else {
        return f;
    };
    for pair in q.split('&') {
        let Some((raw_k, raw_v)) = pair.split_once('=') else {
            continue;
        };
        if raw_v.is_empty() {
            continue;
        }
        let v = percent_decode(raw_v);
        match raw_k {
            "q" => f.q = Some(v),
            "app" => f.app = Some(v),
            "user" => f.user = Some(v),
            "verb" => f.verb = Some(v),
            "min_ms" => {
                if let Ok(ms) = v.parse::<f64>() {
                    if ms >= 0.0 {
                        f.min_duration_us = Some((ms * 1000.0) as u64);
                    }
                }
            }
            "min_us" => {
                if let Ok(us) = v.parse::<u64>() {
                    f.min_duration_us = Some(us);
                }
            }
            "errors_only" => {
                if let Some(b) = parse_bool_param(&v) {
                    f.errors_only = b;
                }
            }
            "slow_only" => {
                if let Some(b) = parse_bool_param(&v) {
                    f.slow_only = b;
                }
            }
            "cache" => {
                if v.eq_ignore_ascii_case("hit") || v == "true" || v == "1" {
                    f.cache_hit = Some(true);
                } else if v.eq_ignore_ascii_case("miss") || v == "false" || v == "0" {
                    f.cache_hit = Some(false);
                }
            }
            "tx_id" => {
                if let Ok(id) = v.parse::<u64>() {
                    f.tx_id = Some(id);
                }
            }
            "statement_hash" | "hash" => f.statement_hash = Some(v),
            "trace_id" => f.trace_id = Some(v),
            "client_id" => {
                if let Ok(id) = v.parse::<u64>() {
                    f.client_id = Some(id);
                }
            }
            "exclude_admin" => {
                if let Some(b) = parse_bool_param(&v) {
                    f.exclude_admin = b;
                }
            }
            "before_id" => {
                if let Ok(id) = v.parse::<u64>() {
                    f.before_id = Some(id);
                }
            }
            "after_id" => {
                if let Ok(id) = v.parse::<u64>() {
                    f.after_id = Some(id);
                }
            }
            "limit" => {
                if let Ok(n) = v.parse::<usize>() {
                    f.limit = n.clamp(1, 1000);
                }
            }
            _ => {}
        }
    }
    f
}

/// Returns the advertised SpectraConsole capability list for this SpectraPG instance.
fn spectrapg_capabilities(admin_cfg: &AdminSection, ha_enabled: bool) -> Vec<&'static str> {
    let mut caps = vec![
        "pools",
        "diagnostics",
        "queries",
        "alerts",
        "errors",
        "explain",
        "catalog",
        "correlate",
        "detections",
    ];
    if admin_cfg.enable_sql_runner {
        caps.push("sql_runner");
    }
    if ha_enabled {
        caps.push("ha");
    }
    caps
}

/// Handles HTTP requests on the `:6433` Built-In Admin UI, Telemetry API, and Prometheus `/metrics` endpoint.
pub async fn handle_admin_request(
    req: Request<hyper::body::Incoming>,
    pool: Arc<TransactionPool>,
    observe: ObservabilityEngine,
    catalog: CatalogCache,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    handle_admin_request_with_config(req, pool, observe, catalog, Arc::new(AdminSection::default()))
        .await
}

/// Handles HTTP requests on the `:6433` Admin endpoint with explicit `AdminSection` configuration.
pub async fn handle_admin_request_with_config(
    req: Request<hyper::body::Incoming>,
    pool: Arc<TransactionPool>,
    observe: ObservabilityEngine,
    catalog: CatalogCache,
    admin_cfg: Arc<AdminSection>,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let raw_query = req.uri().query().map(|s| s.to_string());
    let cors_origin = resolve_cors_origin(
        req.headers().get("origin").and_then(|v| v.to_str().ok()),
        &admin_cfg.cors_allowed_origins,
    );

    if method == Method::OPTIONS {
        return Ok(cors_preflight_resp(cors_origin.as_deref()));
    }

    let is_public_route = matches!(
        (method.clone(), path.as_str()),
        (Method::GET, "/")
            | (Method::GET, "/ui")
            | (Method::GET, "/admin")
            | (Method::GET, "/dashboard")
            | (Method::GET, "/favicon.svg")
            | (Method::GET, "/favicon.ico")
            | (Method::GET, "/healthz")
            | (Method::GET, "/api/v1/status")
            | (Method::GET, "/admin/api/v1/status")
    ) || (method == Method::GET && path == "/metrics" && !admin_cfg.require_auth_for_metrics);

    if !is_public_route && !verify_admin_token(&req, &admin_cfg.admin_token) {
        spectrapg_observe::security::PgSecurityDetections::global()
            .record_admin_auth_failure(&path);
        return Ok(diagnostic_resp_cors(
            error_codes::PG_CFG_0001
                .envelope("Valid SPECTRA_PG_ADMIN_TOKEN is required to access Admin API endpoints"),
            cors_origin.as_deref(),
        ));
    }

    match (method, path.as_str()) {
        (Method::GET, "/")
        | (Method::GET, "/ui")
        | (Method::GET, "/admin")
        | (Method::GET, "/dashboard") => {
            if !admin_cfg.enable_ui {
                spectrapg_observe::security::PgSecurityDetections::global()
                    .record_admin_quarantine_hit(&path);
            }
            Ok(admin_ui::handle_dashboard(admin_cfg.enable_ui))
        }

        (Method::GET, "/favicon.svg") | (Method::GET, "/favicon.ico") => {
            Ok(admin_ui::handle_favicon())
        }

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
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::GET, "/api/v1/diagnostics/catalog")
        | (Method::GET, "/admin/api/v1/diagnostics/catalog") => Ok(json_resp_cors(
            StatusCode::OK,
            error_codes::CATALOG_JSON.as_bytes().to_vec(),
            cors_origin.as_deref(),
        )),

        (Method::GET, "/api/v1/security/detections")
        | (Method::GET, "/admin/api/v1/security/detections") => {
            use spectrapg_observe::security::{PgSecurityDetections, PostureCheck};
            let token_set = !admin_cfg.admin_token.is_empty();
            let loopback_bind = is_loopback_bind_from_env();
            let posture = vec![
                PostureCheck {
                    id: "PG-POSTURE-01".to_string(),
                    vector_id: "V10".to_string(),
                    status: if token_set {
                        "pass"
                    } else if loopback_bind {
                        "warn"
                    } else {
                        "fail"
                    }
                    .to_string(),
                    title: "SPECTRA_PG_ADMIN_TOKEN configured".to_string(),
                    detail: if token_set {
                        "SPECTRA_PG_ADMIN_TOKEN is active for :6433 Admin API".to_string()
                    } else if loopback_bind {
                        "SPECTRA_PG_ADMIN_TOKEN is unset (loopback-only local dev mode)".to_string()
                    } else {
                        "SPECTRA_PG_ADMIN_TOKEN is unset on non-loopback bind (failing closed)".to_string()
                    },
                    remediation: "Set SPECTRA_PG_ADMIN_TOKEN in SpectraPG and SpectraConsole".to_string(),
                },
                PostureCheck {
                    id: "PG-POSTURE-02".to_string(),
                    vector_id: "V10".to_string(),
                    status: if !admin_cfg.enable_ui { "pass" } else { "warn" }.to_string(),
                    title: "Embedded admin UI quarantine".to_string(),
                    detail: if !admin_cfg.enable_ui {
                        "admin.enable_ui is false (managed by SpectraConsole)".to_string()
                    } else {
                        "admin.enable_ui is true; disable when managed by SpectraConsole".to_string()
                    },
                    remediation: "Set SPECTRA_PG__ADMIN__ENABLE_UI=false when deploying behind SpectraConsole".to_string(),
                },
                PostureCheck {
                    id: "PG-POSTURE-03".to_string(),
                    vector_id: "V10".to_string(),
                    status: if !admin_cfg.allow_write_queries { "pass" } else { "warn" }.to_string(),
                    title: "Admin SQL runner write queries disabled".to_string(),
                    detail: if !admin_cfg.allow_write_queries {
                        "allow_write_queries is false (read-only SQL inspection)".to_string()
                    } else {
                        "allow_write_queries is true (Admin SQL runner permits mutating SQL)".to_string()
                    },
                    remediation: "Keep admin.allow_write_queries = false in production unless explicitly needed".to_string(),
                },
                PostureCheck {
                    id: "PG-POSTURE-04".to_string(),
                    vector_id: "V5".to_string(),
                    status: "pass".to_string(),
                    title: "PostgREST exp/nbf & privileged role guards active".to_string(),
                    detail: "spectrapg-rest enforces JWT exp/nbf (±60s) and blocks superuser roles (postgres, rds_superuser, supabase_admin)".to_string(),
                    remediation: "Keep :3000 on private networking behind SpectraGQL".to_string(),
                },
            ];
            let report = PgSecurityDetections::global().build_report(posture, token_set);
            let body = serde_json::to_vec(&report).unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::GET, "/api/v1/status") | (Method::GET, "/admin/api/v1/status") => {
            let snap = pool.metrics_snapshot();
            let ha_enabled = pool.ha_coordinator().is_some();
            let downstream_target = format!("postgres://{}", snap.database);
            let body = serde_json::to_vec(&json!({
                "schema": "spectra.service-status/v1",
                "service": "spectrapg",
                "display_name": "SpectraPG Pooler",
                "version": env!("CARGO_PKG_VERSION"),
                "node_kind": "storage_gateway",
                "observability_role": "trace_correlator",
                "protocols": ["postgres-wire", "postgrest-http"],
                "upstream_sources": ["pg-clients"],
                "downstream_targets": [downstream_target],
                "api_prefix": "/api/v1",
                "capabilities": spectrapg_capabilities(&admin_cfg, ha_enabled),
                "ha_enabled": ha_enabled,
                "enable_ui": admin_cfg.enable_ui,
                "enable_sql_runner": admin_cfg.enable_sql_runner,
                "allow_write_queries": admin_cfg.allow_write_queries,
                "auth_required": !admin_cfg.admin_token.is_empty(),
                "max_query_rows": admin_cfg.max_query_rows,
                "query_timeout_ms": admin_cfg.query_timeout_ms,
                "databases": [snap.database],
            }))
            .unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::GET, "/metrics") => {
            let snap = pool.metrics_snapshot();
            let mut prom =
                observe.render_prometheus_metrics(snap.active_backends, snap.idle_backends);
            if let Some(ha) = pool.ha_coordinator() {
                prom.push_str("# HELP spectrapg_ha_state Current HA state (0=healthy, 1=switching, 2=degraded)\n");
                prom.push_str("# TYPE spectrapg_ha_state gauge\n");
                prom.push_str("# HELP spectrapg_ha_switchovers_total Total HA primary switchovers by trigger reason\n");
                prom.push_str("# TYPE spectrapg_ha_switchovers_total counter\n");
                prom.push_str("# HELP spectrapg_ha_switchover_duration_seconds Duration of the last completed HA switchover in seconds\n");
                prom.push_str("# TYPE spectrapg_ha_switchover_duration_seconds gauge\n");
                prom.push_str("# HELP spectrapg_ha_held_transactions Current number of client transactions held during HA switchover\n");
                prom.push_str("# TYPE spectrapg_ha_held_transactions gauge\n");
                prom.push_str("# HELP spectrapg_ha_node_up Whether a candidate HA node is reachable (1=up, 0=down)\n");
                prom.push_str("# TYPE spectrapg_ha_node_up gauge\n");
                prom.push_str("# HELP spectrapg_ha_replica_lag_bytes Observed WAL replication lag in bytes for replica nodes\n");
                prom.push_str("# TYPE spectrapg_ha_replica_lag_bytes gauge\n");
                prom.push_str(&ha.render_prometheus_metrics());
            }
            Ok(text_resp(StatusCode::OK, "text/plain; version=0.0.4", prom))
        }

        (Method::GET, "/api/v1/ha") => {
            if let Some(ha) = pool.ha_coordinator() {
                let body = serde_json::to_vec(&ha.topology_snapshot()).unwrap_or_default();
                Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
            } else {
                let snap = pool.metrics_snapshot();
                let body = serde_json::to_vec(&json!({
                    "database": snap.database,
                    "mode": "disabled",
                    "ha_enabled": false,
                    "active_primary": pool.active_upstream_addr(),
                    "nodes": []
                }))
                .unwrap_or_default();
                Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
            }
        }

        (Method::POST, "/api/v1/ha/reprobe") => {
            if let Some(ha) = pool.ha_coordinator() {
                let snap = ha.trigger_immediate_probe().await;
                let body = serde_json::to_vec(&snap).unwrap_or_default();
                Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
            } else {
                Ok(json_resp_cors(
                    StatusCode::BAD_REQUEST,
                    serde_json::to_vec(&json!({ "error": "HA is not enabled for this database" }))
                        .unwrap_or_default(),
                    cors_origin.as_deref(),
                ))
            }
        }

        (Method::GET, "/api/v1/pools") => {
            let snap = pool.metrics_snapshot();
            let body = serde_json::to_vec(&snap).unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::GET, "/api/v1/diagnostics") => {
            let diag = observe.diagnostics_summary(100);
            let body = serde_json::to_vec(&diag).unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::GET, "/api/v1/queries") => {
            let filter = parse_query_filter(raw_query.as_deref());
            let page = observe.query_stream(&filter);
            let body = serde_json::to_vec(&page).unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::POST, "/api/v1/queries/clear") => {
            let cleared = observe.clear_queries();
            let body = serde_json::to_vec(&json!({ "cleared": cleared })).unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::POST, "/api/v1/observability/capture-mode") => {
            let body_bytes = match req.into_body().collect().await {
                Ok(c) => c.to_bytes(),
                Err(e) => {
                    return Ok(json_resp_cors(
                        StatusCode::BAD_REQUEST,
                        serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                        cors_origin.as_deref(),
                    ));
                }
            };
            let payload: UpdateCaptureModeRequest = match serde_json::from_slice(&body_bytes) {
                Ok(p) => p,
                Err(e) => {
                    return Ok(json_resp_cors(
                        StatusCode::BAD_REQUEST,
                        serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                        cors_origin.as_deref(),
                    ));
                }
            };
            let Some(next_mode) = QueryCaptureMode::from_str_lossy(&payload.capture_mode) else {
                return Ok(json_resp_cors(
                    StatusCode::BAD_REQUEST,
                    serde_json::to_vec(&json!({
                        "error": "Invalid capture_mode; expected one of: all, slow_and_errors, sampled, off"
                    }))
                    .unwrap_or_default(),
                    cors_origin.as_deref(),
                ));
            };
            let (prev_mode, revert_at_ms) =
                observe.set_capture_mode(next_mode, payload.duration_secs);
            let db_name = pool.metrics_snapshot().database;
            log::info!(
                "[db={}] Admin updated observability.capture_mode: {:?} -> {:?} (duration_secs={:?})",
                db_name,
                prev_mode,
                next_mode,
                payload.duration_secs
            );
            let body = serde_json::to_vec(&json!({
                "database": db_name,
                "previous_mode": prev_mode,
                "capture_mode": next_mode,
                "default_capture_mode": observe.default_capture_mode(),
                "revert_at_ms": revert_at_ms,
            }))
            .unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::POST, "/api/v1/observability/param-capture-mode") => {
            let body_bytes = match req.into_body().collect().await {
                Ok(c) => c.to_bytes(),
                Err(e) => {
                    return Ok(json_resp_cors(
                        StatusCode::BAD_REQUEST,
                        serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                        cors_origin.as_deref(),
                    ));
                }
            };
            let payload: UpdateParamCaptureModeRequest = match serde_json::from_slice(&body_bytes) {
                Ok(p) => p,
                Err(e) => {
                    return Ok(json_resp_cors(
                        StatusCode::BAD_REQUEST,
                        serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                        cors_origin.as_deref(),
                    ));
                }
            };
            let Some(next_mode) = ParamCaptureMode::from_str_lossy(&payload.param_capture_mode)
            else {
                return Ok(json_resp_cors(
                    StatusCode::BAD_REQUEST,
                    serde_json::to_vec(&json!({
                        "error": "Invalid param_capture_mode; expected one of: none, redacted, safe, raw"
                    }))
                    .unwrap_or_default(),
                    cors_origin.as_deref(),
                ));
            };
            let (prev_mode, revert_at_ms) =
                match observe.set_param_capture_mode(next_mode, payload.duration_secs) {
                    Ok(v) => v,
                    Err(msg) => {
                        return Ok(json_resp_cors(
                            StatusCode::FORBIDDEN,
                            serde_json::to_vec(&json!({
                                "error": msg,
                                "max_param_capture_mode": observe.max_param_capture_mode(),
                            }))
                            .unwrap_or_default(),
                            cors_origin.as_deref(),
                        ));
                    }
                };
            let db_name = pool.metrics_snapshot().database;
            if next_mode == ParamCaptureMode::Raw {
                log::warn!(
                    "[db={}] Admin escalated observability.param_capture_mode: {:?} -> Raw (duration_secs={:?})",
                    db_name,
                    prev_mode,
                    payload.duration_secs
                );
            } else {
                log::info!(
                    "[db={}] Admin updated observability.param_capture_mode: {:?} -> {:?} (duration_secs={:?})",
                    db_name,
                    prev_mode,
                    next_mode,
                    payload.duration_secs
                );
            }
            let body = serde_json::to_vec(&json!({
                "database": db_name,
                "previous_mode": prev_mode,
                "param_capture_mode": next_mode,
                "default_param_capture_mode": observe.default_param_capture_mode(),
                "max_param_capture_mode": observe.max_param_capture_mode(),
                "revert_at_ms": revert_at_ms,
            }))
            .unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::POST, "/api/v1/query") => {
            if !admin_cfg.enable_sql_runner {
                return Ok(json_resp_cors(
                    StatusCode::FORBIDDEN,
                    serde_json::to_vec(&json!({
                        "error": "Admin SQL Runner is disabled (admin.enable_sql_runner = false)"
                    }))
                    .unwrap_or_default(),
                    cors_origin.as_deref(),
                ));
            }
            let body_bytes = match req.into_body().collect().await {
                Ok(c) => c.to_bytes(),
                Err(e) => {
                    return Ok(json_resp_cors(
                        StatusCode::BAD_REQUEST,
                        serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                        cors_origin.as_deref(),
                    ));
                }
            };
            let payload: AdminSqlRequest = match serde_json::from_slice(&body_bytes) {
                Ok(p) => p,
                Err(e) => {
                    return Ok(json_resp_cors(
                        StatusCode::BAD_REQUEST,
                        serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                        cors_origin.as_deref(),
                    ));
                }
            };
            let requested_read_only = payload.read_only.unwrap_or(true);
            if !requested_read_only && !admin_cfg.allow_write_queries {
                return Ok(diagnostic_resp_cors(
                    error_codes::PG_CFG_0007.envelope(
                        "Write queries are disabled (admin.allow_write_queries = false). Run in read-only mode or enable write queries explicitly.",
                    ),
                    cors_origin.as_deref(),
                ));
            }
            let opts = AdminQueryOptions {
                read_only: requested_read_only,
                max_rows: payload
                    .max_rows
                    .unwrap_or(admin_cfg.max_query_rows)
                    .min(5_000),
                timeout_ms: payload
                    .timeout_ms
                    .unwrap_or(admin_cfg.query_timeout_ms)
                    .min(30_000),
            };
            match pool.execute_admin_sql(&payload.sql, opts).await {
                Ok(res) => {
                    let body = serde_json::to_vec(&res).unwrap_or_default();
                    Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
                }
                Err(e) => Ok(json_resp_cors(
                    StatusCode::BAD_REQUEST,
                    serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                    cors_origin.as_deref(),
                )),
            }
        }

        (Method::GET, "/api/v1/alerts/n-plus-one") => {
            let diag = observe.diagnostics_summary(0);
            let body = serde_json::to_vec(&diag.n_plus_one_alerts).unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::GET, "/api/v1/alerts/idle-in-tx") => {
            let diag = observe.diagnostics_summary(0);
            let body = serde_json::to_vec(&diag.idle_in_tx_alerts).unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::GET, "/api/v1/alerts/bloat") => {
            let diag = observe.diagnostics_summary(0);
            let body = serde_json::to_vec(&diag.bloat_alerts).unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::GET, "/api/v1/errors") => {
            let diag = observe.diagnostics_summary(0);
            let body = serde_json::to_vec(&diag.recent_errors).unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::GET, "/api/v1/explain-candidates") => {
            let diag = observe.diagnostics_summary(0);
            let body = serde_json::to_vec(&diag.shadow_explain_candidates).unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::GET, "/api/v1/catalog") => {
            let snap = catalog.snapshot();
            let body = serde_json::to_vec(&*snap).unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::GET, "/api/v1/correlate") | (Method::GET, "/api/v1/correlate/operations") => {
            let db_name = pool.metrics_snapshot().database;
            let overview = observe.correlation_overview(Some(&db_name));
            let body = serde_json::to_vec(&overview).unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::POST, "/api/v1/correlate/operations") => {
            let body_bytes = match req.into_body().collect().await {
                Ok(c) => c.to_bytes(),
                Err(e) => {
                    return Ok(json_resp_cors(
                        StatusCode::BAD_REQUEST,
                        serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                        cors_origin.as_deref(),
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
                    Ok(json_resp_cors(
                        StatusCode::ACCEPTED,
                        serde_json::to_vec(&json!({ "registered": true })).unwrap_or_default(),
                        cors_origin.as_deref(),
                    ))
                }
                Err(e) => Ok(json_resp_cors(
                    StatusCode::BAD_REQUEST,
                    serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                    cors_origin.as_deref(),
                )),
            }
        }

        (Method::POST, "/api/v1/correlate/operations/batch") => {
            let body_bytes = match req.into_body().collect().await {
                Ok(c) => c.to_bytes(),
                Err(e) => {
                    return Ok(json_resp_cors(
                        StatusCode::BAD_REQUEST,
                        serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                        cors_origin.as_deref(),
                    ));
                }
            };
            match serde_json::from_slice::<RegisterOperationBatchPayload>(&body_bytes) {
                Ok(batch) => {
                    let mut registered = 0usize;
                    for payload in batch.operations.into_iter().take(64) {
                        observe.register_external_operation(
                            payload.trace_id,
                            payload.operation_name,
                            payload.service,
                            payload.scalar_values,
                        );
                        registered += 1;
                    }
                    Ok(json_resp_cors(
                        StatusCode::ACCEPTED,
                        serde_json::to_vec(&json!({
                            "registered": registered,
                            "skipped": 0
                        }))
                        .unwrap_or_default(),
                        cors_origin.as_deref(),
                    ))
                }
                Err(e) => Ok(json_resp_cors(
                    StatusCode::BAD_REQUEST,
                    serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                    cors_origin.as_deref(),
                )),
            }
        }

        _ => Ok(json_resp_cors(
            StatusCode::NOT_FOUND,
            serde_json::to_vec(&json!({ "error": "Not found" })).unwrap_or_default(),
            cors_origin.as_deref(),
        )),
    }
}

fn resolve_cors_origin(req_origin: Option<&str>, allowed: &[String]) -> Option<String> {
    if allowed.is_empty() {
        return None;
    }
    if allowed.iter().any(|o| o == "*") {
        return Some("*".to_string());
    }
    let origin = req_origin?;
    if allowed.iter().any(|o| o.eq_ignore_ascii_case(origin)) {
        Some(origin.to_string())
    } else {
        None
    }
}

fn text_resp(status: StatusCode, content_type: &str, body: String) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header("content-type", content_type)
        .body(Full::new(Bytes::from(body)))
        .unwrap_or_else(|_| {
            let mut resp = Response::new(Full::new(Bytes::new()));
            *resp.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
            resp
        })
}

fn diagnostic_resp_cors(
    envelope: error_codes::DiagnosticEnvelope,
    cors_origin: Option<&str>,
) -> Response<Full<Bytes>> {
    let trace_id = uuid::Uuid::now_v7().to_string();
    let with_trace = envelope.with_trace_id(trace_id.clone());
    let status = StatusCode::from_u16(with_trace.http_status())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let body = serde_json::to_vec(&with_trace.to_json()).unwrap_or_default();
    let mut builder = Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .header(
            error_codes::HEADER_DIAGNOSTIC_SCHEMA,
            error_codes::DIAGNOSTIC_ENVELOPE_SCHEMA,
        )
        .header(error_codes::HEADER_ERROR_CODE, with_trace.code())
        .header(error_codes::HEADER_TRACE_ID, trace_id);
    if let Some(origin) = cors_origin {
        builder = builder
            .header("access-control-allow-origin", origin)
            .header("access-control-allow-methods", "GET, POST, OPTIONS")
            .header(
                "access-control-allow-headers",
                "content-type, authorization, x-admin-token, x-spectra-admin-token",
            )
            .header("vary", "Origin");
    }
    builder.body(Full::new(Bytes::from(body))).unwrap_or_else(|_| {
        let mut resp = Response::new(Full::new(Bytes::new()));
        *resp.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
        resp
    })
}

fn json_resp_cors(
    status: StatusCode,
    body: Vec<u8>,
    cors_origin: Option<&str>,
) -> Response<Full<Bytes>> {
    let mut builder = Response::builder()
        .status(status)
        .header("content-type", "application/json");
    if let Some(origin) = cors_origin {
        builder = builder
            .header("access-control-allow-origin", origin)
            .header("access-control-allow-methods", "GET, POST, OPTIONS")
            .header(
                "access-control-allow-headers",
                "content-type, authorization, x-admin-token, x-spectra-admin-token",
            )
            .header("vary", "Origin");
    }
    builder.body(Full::new(Bytes::from(body))).unwrap_or_else(|_| {
        let mut resp = Response::new(Full::new(Bytes::new()));
        *resp.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
        resp
    })
}

fn cors_preflight_resp(cors_origin: Option<&str>) -> Response<Full<Bytes>> {
    let mut builder = Response::builder().status(StatusCode::NO_CONTENT);
    if let Some(origin) = cors_origin {
        builder = builder
            .header("access-control-allow-origin", origin)
            .header("access-control-allow-methods", "GET, POST, OPTIONS")
            .header(
                "access-control-allow-headers",
                "content-type, authorization, x-admin-token, x-spectra-admin-token",
            )
            .header("access-control-max-age", "86400")
            .header("vary", "Origin");
    }
    builder.body(Full::new(Bytes::new())).unwrap_or_else(|_| {
        let mut resp = Response::new(Full::new(Bytes::new()));
        *resp.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
        resp
    })
}

fn extract_query_param(query: Option<&str>, key: &str) -> Option<String> {
    let q = query?;
    for pair in q.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k == key && !v.is_empty() {
                return Some(percent_decode(v));
            }
        }
    }
    None
}

/// Strict multi-database HTTP handler on `:6433` Admin UI, Telemetry API, and Prometheus `/metrics`.
///
/// Query-data endpoints (`/api/v1/diagnostics`, `/api/v1/queries`, `/api/v1/query`, `/api/v1/alerts/*`,
/// `/api/v1/errors`, `/api/v1/explain-candidates`, `/api/v1/catalog`) strictly require `?db=<name>`
/// with no default/fallback database, guaranteeing zero cross-database telemetry or schema exposure.
pub async fn handle_admin_request_routed(
    req: Request<hyper::body::Incoming>,
    router: Arc<PoolRouter>,
    observe_registry: ObserveRegistry,
    catalog_registry: CatalogRegistry,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    handle_admin_request_routed_with_config(
        req,
        router,
        observe_registry,
        catalog_registry,
        Arc::new(AdminSection::default()),
    )
    .await
}

/// Strict multi-database HTTP handler on `:6433` with explicit `AdminSection` configuration.
pub async fn handle_admin_request_routed_with_config(
    req: Request<hyper::body::Incoming>,
    router: Arc<PoolRouter>,
    observe_registry: ObserveRegistry,
    catalog_registry: CatalogRegistry,
    admin_cfg: Arc<AdminSection>,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let raw_query = req.uri().query().map(|s| s.to_string());
    let query_db = extract_query_param(raw_query.as_deref(), "db");
    let cors_origin = resolve_cors_origin(
        req.headers().get("origin").and_then(|v| v.to_str().ok()),
        &admin_cfg.cors_allowed_origins,
    );

    if method == Method::OPTIONS {
        return Ok(cors_preflight_resp(cors_origin.as_deref()));
    }

    let is_public_route = matches!(
        (method.clone(), path.as_str()),
        (Method::GET, "/")
            | (Method::GET, "/ui")
            | (Method::GET, "/admin")
            | (Method::GET, "/dashboard")
            | (Method::GET, "/favicon.svg")
            | (Method::GET, "/favicon.ico")
            | (Method::GET, "/healthz")
            | (Method::GET, "/api/v1/status")
            | (Method::GET, "/admin/api/v1/status")
    ) || (method == Method::GET && path == "/metrics" && !admin_cfg.require_auth_for_metrics);

    if !is_public_route && !verify_admin_token(&req, &admin_cfg.admin_token) {
        spectrapg_observe::security::PgSecurityDetections::global()
            .record_admin_auth_failure(&path);
        return Ok(diagnostic_resp_cors(
            error_codes::PG_CFG_0001
                .envelope("Valid SPECTRA_PG_ADMIN_TOKEN is required to access Admin API endpoints"),
            cors_origin.as_deref(),
        ));
    }

    match (method, path.as_str()) {
        (Method::GET, "/")
        | (Method::GET, "/ui")
        | (Method::GET, "/admin")
        | (Method::GET, "/dashboard") => {
            if !admin_cfg.enable_ui {
                spectrapg_observe::security::PgSecurityDetections::global()
                    .record_admin_quarantine_hit(&path);
            }
            Ok(admin_ui::handle_dashboard(admin_cfg.enable_ui))
        }

        (Method::GET, "/favicon.svg") | (Method::GET, "/favicon.ico") => {
            Ok(admin_ui::handle_favicon())
        }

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
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::GET, "/api/v1/diagnostics/catalog")
        | (Method::GET, "/admin/api/v1/diagnostics/catalog") => Ok(json_resp_cors(
            StatusCode::OK,
            error_codes::CATALOG_JSON.as_bytes().to_vec(),
            cors_origin.as_deref(),
        )),

        (Method::GET, "/api/v1/security/detections")
        | (Method::GET, "/admin/api/v1/security/detections") => {
            use spectrapg_observe::security::{PgSecurityDetections, PostureCheck};
            let token_set = !admin_cfg.admin_token.is_empty();
            let loopback_bind = is_loopback_bind_from_env();
            let posture = vec![
                PostureCheck {
                    id: "PG-POSTURE-01".to_string(),
                    vector_id: "V10".to_string(),
                    status: if token_set {
                        "pass"
                    } else if loopback_bind {
                        "warn"
                    } else {
                        "fail"
                    }
                    .to_string(),
                    title: "SPECTRA_PG_ADMIN_TOKEN configured".to_string(),
                    detail: if token_set {
                        "SPECTRA_PG_ADMIN_TOKEN is active for :6433 Admin API".to_string()
                    } else if loopback_bind {
                        "SPECTRA_PG_ADMIN_TOKEN is unset (loopback-only local dev mode)".to_string()
                    } else {
                        "SPECTRA_PG_ADMIN_TOKEN is unset on non-loopback bind (failing closed)".to_string()
                    },
                    remediation: "Set SPECTRA_PG_ADMIN_TOKEN in SpectraPG and SpectraConsole".to_string(),
                },
                PostureCheck {
                    id: "PG-POSTURE-02".to_string(),
                    vector_id: "V10".to_string(),
                    status: if !admin_cfg.enable_ui { "pass" } else { "warn" }.to_string(),
                    title: "Embedded admin UI quarantine".to_string(),
                    detail: if !admin_cfg.enable_ui {
                        "admin.enable_ui is false (managed by SpectraConsole)".to_string()
                    } else {
                        "admin.enable_ui is true; disable when managed by SpectraConsole".to_string()
                    },
                    remediation: "Set SPECTRA_PG__ADMIN__ENABLE_UI=false when deploying behind SpectraConsole".to_string(),
                },
                PostureCheck {
                    id: "PG-POSTURE-03".to_string(),
                    vector_id: "V10".to_string(),
                    status: if !admin_cfg.allow_write_queries { "pass" } else { "warn" }.to_string(),
                    title: "Admin SQL runner write queries disabled".to_string(),
                    detail: if !admin_cfg.allow_write_queries {
                        "allow_write_queries is false (read-only SQL inspection)".to_string()
                    } else {
                        "allow_write_queries is true (Admin SQL runner permits mutating SQL)".to_string()
                    },
                    remediation: "Keep admin.allow_write_queries = false in production unless explicitly needed".to_string(),
                },
                PostureCheck {
                    id: "PG-POSTURE-04".to_string(),
                    vector_id: "V5".to_string(),
                    status: "pass".to_string(),
                    title: "PostgREST exp/nbf & privileged role guards active".to_string(),
                    detail: "spectrapg-rest enforces JWT exp/nbf (±60s) and blocks superuser roles (postgres, rds_superuser, supabase_admin)".to_string(),
                    remediation: "Keep :3000 on private networking behind SpectraGQL".to_string(),
                },
            ];
            let report = PgSecurityDetections::global().build_report(posture, token_set);
            let body = serde_json::to_vec(&report).unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::GET, "/api/v1/status") | (Method::GET, "/admin/api/v1/status") => {
            let dbs = router.database_names();
            let ha_enabled = router.has_any_ha_enabled();
            let downstream_targets: Vec<String> =
                dbs.iter().map(|db| format!("postgres://{db}")).collect();
            let body = serde_json::to_vec(&json!({
                "schema": "spectra.service-status/v1",
                "service": "spectrapg",
                "display_name": "SpectraPG Pooler",
                "version": env!("CARGO_PKG_VERSION"),
                "node_kind": "storage_gateway",
                "observability_role": "trace_correlator",
                "protocols": ["postgres-wire", "postgrest-http"],
                "upstream_sources": ["pg-clients"],
                "downstream_targets": downstream_targets,
                "api_prefix": "/api/v1",
                "capabilities": spectrapg_capabilities(&admin_cfg, ha_enabled),
                "ha_enabled": ha_enabled,
                "enable_ui": admin_cfg.enable_ui,
                "enable_sql_runner": admin_cfg.enable_sql_runner,
                "allow_write_queries": admin_cfg.allow_write_queries,
                "auth_required": !admin_cfg.admin_token.is_empty(),
                "max_query_rows": admin_cfg.max_query_rows,
                "query_timeout_ms": admin_cfg.query_timeout_ms,
                "databases": dbs,
            }))
            .unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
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
            let mut prom = observe_registry.render_prometheus_metrics_multi(&pool_stats);
            prom.push_str(&router.render_ha_prometheus_metrics());
            Ok(text_resp(StatusCode::OK, "text/plain; version=0.0.4", prom))
        }

        (Method::GET, "/api/v1/ha") => {
            let Some(db_name) = query_db else {
                return Ok(diagnostic_resp_cors(
                    error_codes::PG_CFG_0004
                        .envelope("Explicit ?db=<name> query parameter is required"),
                    cors_origin.as_deref(),
                ));
            };
            let Some(pool) = router.get_pool(&db_name) else {
                return Ok(json_resp_cors(
                    StatusCode::NOT_FOUND,
                    serde_json::to_vec(&json!({
                        "error": format!("Database '{}' is not configured", db_name)
                    }))
                    .unwrap_or_default(),
                    cors_origin.as_deref(),
                ));
            };
            if let Some(ha) = pool.ha_coordinator() {
                let body = serde_json::to_vec(&ha.topology_snapshot()).unwrap_or_default();
                Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
            } else {
                let body = serde_json::to_vec(&json!({
                    "database": db_name,
                    "mode": "disabled",
                    "ha_enabled": false,
                    "active_primary": pool.active_upstream_addr(),
                    "nodes": []
                }))
                .unwrap_or_default();
                Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
            }
        }

        (Method::POST, "/api/v1/ha/reprobe") => {
            let Some(db_name) = query_db else {
                return Ok(diagnostic_resp_cors(
                    error_codes::PG_CFG_0004
                        .envelope("Explicit ?db=<name> query parameter is required"),
                    cors_origin.as_deref(),
                ));
            };
            let Some(pool) = router.get_pool(&db_name) else {
                return Ok(json_resp_cors(
                    StatusCode::NOT_FOUND,
                    serde_json::to_vec(&json!({
                        "error": format!("Database '{}' is not configured", db_name)
                    }))
                    .unwrap_or_default(),
                    cors_origin.as_deref(),
                ));
            };
            if let Some(ha) = pool.ha_coordinator() {
                let snap = ha.trigger_immediate_probe().await;
                let body = serde_json::to_vec(&snap).unwrap_or_default();
                Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
            } else {
                Ok(json_resp_cors(
                    StatusCode::BAD_REQUEST,
                    serde_json::to_vec(&json!({
                        "error": format!("HA is not enabled for database '{}'", db_name)
                    }))
                    .unwrap_or_default(),
                    cors_origin.as_deref(),
                ))
            }
        }

        (Method::GET, "/api/v1/pools") => {
            let snap = router.metrics_snapshot();
            let body = serde_json::to_vec(&snap).unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::POST, "/api/v1/queries/clear") => {
            let Some(db_name) = query_db else {
                return Ok(diagnostic_resp_cors(
                    error_codes::PG_CFG_0004
                        .envelope("Explicit ?db=<name> query parameter is required"),
                    cors_origin.as_deref(),
                ));
            };
            let Some(observe) = observe_registry.get(&db_name) else {
                return Ok(json_resp_cors(
                    StatusCode::NOT_FOUND,
                    serde_json::to_vec(&json!({
                        "error": format!("Database '{}' is not configured", db_name)
                    }))
                    .unwrap_or_default(),
                    cors_origin.as_deref(),
                ));
            };
            let cleared = observe.clear_queries();
            let body = serde_json::to_vec(&json!({ "cleared": cleared, "database": db_name }))
                .unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::POST, "/api/v1/observability/capture-mode") => {
            let body_bytes = match req.into_body().collect().await {
                Ok(c) => c.to_bytes(),
                Err(e) => {
                    return Ok(json_resp_cors(
                        StatusCode::BAD_REQUEST,
                        serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                        cors_origin.as_deref(),
                    ));
                }
            };
            let payload: UpdateCaptureModeRequest = match serde_json::from_slice(&body_bytes) {
                Ok(p) => p,
                Err(e) => {
                    return Ok(json_resp_cors(
                        StatusCode::BAD_REQUEST,
                        serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                        cors_origin.as_deref(),
                    ));
                }
            };
            let target_db = payload.database.filter(|d| !d.is_empty()).or(query_db);
            let Some(db_name) = target_db else {
                return Ok(diagnostic_resp_cors(
                    error_codes::PG_CFG_0004.envelope(
                        "Explicit 'database' field or ?db=<name> query parameter is required",
                    ),
                    cors_origin.as_deref(),
                ));
            };
            let Some(observe) = observe_registry.get(&db_name) else {
                return Ok(json_resp_cors(
                    StatusCode::NOT_FOUND,
                    serde_json::to_vec(&json!({
                        "error": format!("Database '{}' is not configured", db_name)
                    }))
                    .unwrap_or_default(),
                    cors_origin.as_deref(),
                ));
            };
            let Some(next_mode) = QueryCaptureMode::from_str_lossy(&payload.capture_mode) else {
                return Ok(json_resp_cors(
                    StatusCode::BAD_REQUEST,
                    serde_json::to_vec(&json!({
                        "error": "Invalid capture_mode; expected one of: all, slow_and_errors, sampled, off"
                    }))
                    .unwrap_or_default(),
                    cors_origin.as_deref(),
                ));
            };
            let (prev_mode, revert_at_ms) =
                observe.set_capture_mode(next_mode, payload.duration_secs);
            log::info!(
                "[db={}] Admin updated observability.capture_mode: {:?} -> {:?} (duration_secs={:?})",
                db_name,
                prev_mode,
                next_mode,
                payload.duration_secs
            );
            let body = serde_json::to_vec(&json!({
                "database": db_name,
                "previous_mode": prev_mode,
                "capture_mode": next_mode,
                "default_capture_mode": observe.default_capture_mode(),
                "revert_at_ms": revert_at_ms,
            }))
            .unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::POST, "/api/v1/observability/param-capture-mode") => {
            let body_bytes = match req.into_body().collect().await {
                Ok(c) => c.to_bytes(),
                Err(e) => {
                    return Ok(json_resp_cors(
                        StatusCode::BAD_REQUEST,
                        serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                        cors_origin.as_deref(),
                    ));
                }
            };
            let payload: UpdateParamCaptureModeRequest = match serde_json::from_slice(&body_bytes) {
                Ok(p) => p,
                Err(e) => {
                    return Ok(json_resp_cors(
                        StatusCode::BAD_REQUEST,
                        serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                        cors_origin.as_deref(),
                    ));
                }
            };
            let target_db = payload.database.filter(|d| !d.is_empty()).or(query_db);
            let Some(db_name) = target_db else {
                return Ok(diagnostic_resp_cors(
                    error_codes::PG_CFG_0004.envelope(
                        "Explicit 'database' field or ?db=<name> query parameter is required",
                    ),
                    cors_origin.as_deref(),
                ));
            };
            let Some(observe) = observe_registry.get(&db_name) else {
                return Ok(json_resp_cors(
                    StatusCode::NOT_FOUND,
                    serde_json::to_vec(&json!({
                        "error": format!("Database '{}' is not configured", db_name)
                    }))
                    .unwrap_or_default(),
                    cors_origin.as_deref(),
                ));
            };
            let Some(next_mode) = ParamCaptureMode::from_str_lossy(&payload.param_capture_mode)
            else {
                return Ok(json_resp_cors(
                    StatusCode::BAD_REQUEST,
                    serde_json::to_vec(&json!({
                        "error": "Invalid param_capture_mode; expected one of: none, redacted, safe, raw"
                    }))
                    .unwrap_or_default(),
                    cors_origin.as_deref(),
                ));
            };
            let (prev_mode, revert_at_ms) =
                match observe.set_param_capture_mode(next_mode, payload.duration_secs) {
                    Ok(v) => v,
                    Err(msg) => {
                        return Ok(json_resp_cors(
                            StatusCode::FORBIDDEN,
                            serde_json::to_vec(&json!({
                                "error": msg,
                                "max_param_capture_mode": observe.max_param_capture_mode(),
                            }))
                            .unwrap_or_default(),
                            cors_origin.as_deref(),
                        ));
                    }
                };
            if next_mode == ParamCaptureMode::Raw {
                log::warn!(
                    "[db={}] Admin escalated observability.param_capture_mode: {:?} -> Raw (duration_secs={:?})",
                    db_name,
                    prev_mode,
                    payload.duration_secs
                );
            } else {
                log::info!(
                    "[db={}] Admin updated observability.param_capture_mode: {:?} -> {:?} (duration_secs={:?})",
                    db_name,
                    prev_mode,
                    next_mode,
                    payload.duration_secs
                );
            }
            let body = serde_json::to_vec(&json!({
                "database": db_name,
                "previous_mode": prev_mode,
                "param_capture_mode": next_mode,
                "default_param_capture_mode": observe.default_param_capture_mode(),
                "max_param_capture_mode": observe.max_param_capture_mode(),
                "revert_at_ms": revert_at_ms,
            }))
            .unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::GET, "/api/v1/queries")
        | (Method::GET, "/api/v1/diagnostics")
        | (Method::GET, "/api/v1/alerts/n-plus-one")
        | (Method::GET, "/api/v1/alerts/idle-in-tx")
        | (Method::GET, "/api/v1/alerts/bloat")
        | (Method::GET, "/api/v1/errors")
        | (Method::GET, "/api/v1/explain-candidates")
        | (Method::GET, "/api/v1/correlate")
        | (Method::GET, "/api/v1/correlate/operations") => {
            let Some(db_name) = query_db else {
                return Ok(diagnostic_resp_cors(
                    error_codes::PG_CFG_0004
                        .envelope("Explicit ?db=<name> query parameter is required"),
                    cors_origin.as_deref(),
                ));
            };
            let Some(observe) = observe_registry.get(&db_name) else {
                return Ok(json_resp_cors(
                    StatusCode::NOT_FOUND,
                    serde_json::to_vec(&json!({
                        "error": format!("Database '{}' is not configured", db_name)
                    }))
                    .unwrap_or_default(),
                    cors_origin.as_deref(),
                ));
            };
            let body = match path.as_str() {
                "/api/v1/queries" => {
                    let filter = parse_query_filter(raw_query.as_deref());
                    serde_json::to_vec(&observe.query_stream(&filter))
                }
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
                "/api/v1/correlate" | "/api/v1/correlate/operations" => {
                    serde_json::to_vec(&observe.correlation_overview(Some(&db_name)))
                }
                _ => Ok(Vec::new()),
            }
            .unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::POST, "/api/v1/query") => {
            if !admin_cfg.enable_sql_runner {
                return Ok(json_resp_cors(
                    StatusCode::FORBIDDEN,
                    serde_json::to_vec(&json!({
                        "error": "Admin SQL Runner is disabled (admin.enable_sql_runner = false)"
                    }))
                    .unwrap_or_default(),
                    cors_origin.as_deref(),
                ));
            }
            let body_bytes = match req.into_body().collect().await {
                Ok(c) => c.to_bytes(),
                Err(e) => {
                    return Ok(json_resp_cors(
                        StatusCode::BAD_REQUEST,
                        serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                        cors_origin.as_deref(),
                    ));
                }
            };
            let payload: AdminSqlRequest = match serde_json::from_slice(&body_bytes) {
                Ok(p) => p,
                Err(e) => {
                    return Ok(json_resp_cors(
                        StatusCode::BAD_REQUEST,
                        serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                        cors_origin.as_deref(),
                    ));
                }
            };
            let target_db = payload.database.filter(|d| !d.is_empty()).or(query_db);
            let Some(db_name) = target_db else {
                return Ok(diagnostic_resp_cors(
                    error_codes::PG_CFG_0004.envelope(
                        "Explicit 'database' field or ?db=<name> query parameter is required",
                    ),
                    cors_origin.as_deref(),
                ));
            };
            let Some(pool) = router.get_pool(&db_name) else {
                return Ok(json_resp_cors(
                    StatusCode::NOT_FOUND,
                    serde_json::to_vec(&json!({
                        "error": format!("Database '{}' is not configured", db_name)
                    }))
                    .unwrap_or_default(),
                    cors_origin.as_deref(),
                ));
            };
            let requested_read_only = payload.read_only.unwrap_or(true);
            if !requested_read_only && !admin_cfg.allow_write_queries {
                return Ok(diagnostic_resp_cors(
                    error_codes::PG_CFG_0007.envelope(
                        "Write queries are disabled (admin.allow_write_queries = false). Run in read-only mode or enable write queries explicitly.",
                    ),
                    cors_origin.as_deref(),
                ));
            }
            let opts = AdminQueryOptions {
                read_only: requested_read_only,
                max_rows: payload
                    .max_rows
                    .unwrap_or(admin_cfg.max_query_rows)
                    .min(5_000),
                timeout_ms: payload
                    .timeout_ms
                    .unwrap_or(admin_cfg.query_timeout_ms)
                    .min(30_000),
            };
            match pool.execute_admin_sql(&payload.sql, opts).await {
                Ok(res) => {
                    let body = serde_json::to_vec(&res).unwrap_or_default();
                    Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
                }
                Err(e) => Ok(json_resp_cors(
                    StatusCode::BAD_REQUEST,
                    serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                    cors_origin.as_deref(),
                )),
            }
        }

        (Method::GET, "/api/v1/catalog") => {
            let Some(db_name) = query_db else {
                return Ok(diagnostic_resp_cors(
                    error_codes::PG_CFG_0004
                        .envelope("Explicit ?db=<name> query parameter is required"),
                    cors_origin.as_deref(),
                ));
            };
            let Some(catalog) = catalog_registry.get(&db_name) else {
                return Ok(json_resp_cors(
                    StatusCode::NOT_FOUND,
                    serde_json::to_vec(&json!({
                        "error": format!("Database '{}' is not configured", db_name)
                    }))
                    .unwrap_or_default(),
                    cors_origin.as_deref(),
                ));
            };
            let snap = catalog.snapshot();
            let body = serde_json::to_vec(&*snap).unwrap_or_default();
            Ok(json_resp_cors(StatusCode::OK, body, cors_origin.as_deref()))
        }

        (Method::POST, "/api/v1/correlate/operations") => {
            let body_bytes = match req.into_body().collect().await {
                Ok(c) => c.to_bytes(),
                Err(e) => {
                    return Ok(json_resp_cors(
                        StatusCode::BAD_REQUEST,
                        serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                        cors_origin.as_deref(),
                    ));
                }
            };
            match serde_json::from_slice::<RegisterOperationPayload>(&body_bytes) {
                Ok(payload) => {
                    let target_db = payload.database.filter(|d| !d.is_empty()).or(query_db);
                    let Some(db_name) = target_db else {
                        return Ok(json_resp_cors(
                            StatusCode::BAD_REQUEST,
                            serde_json::to_vec(&json!({
                                "error": "Explicit 'database' field or ?db=<name> query parameter is required"
                            }))
                            .unwrap_or_default(),
                            cors_origin.as_deref(),
                        ));
                    };
                    let Some(observe) = observe_registry.get(&db_name) else {
                        return Ok(json_resp_cors(
                            StatusCode::NOT_FOUND,
                            serde_json::to_vec(&json!({
                                "error": format!("Database '{}' is not configured", db_name)
                            }))
                            .unwrap_or_default(),
                            cors_origin.as_deref(),
                        ));
                    };
                    observe.register_external_operation(
                        payload.trace_id,
                        payload.operation_name,
                        payload.service,
                        payload.scalar_values,
                    );
                    Ok(json_resp_cors(
                        StatusCode::ACCEPTED,
                        serde_json::to_vec(&json!({ "registered": true, "database": db_name }))
                            .unwrap_or_default(),
                        cors_origin.as_deref(),
                    ))
                }
                Err(e) => Ok(json_resp_cors(
                    StatusCode::BAD_REQUEST,
                    serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                    cors_origin.as_deref(),
                )),
            }
        }

        (Method::POST, "/api/v1/correlate/operations/batch") => {
            let body_bytes = match req.into_body().collect().await {
                Ok(c) => c.to_bytes(),
                Err(e) => {
                    return Ok(json_resp_cors(
                        StatusCode::BAD_REQUEST,
                        serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                        cors_origin.as_deref(),
                    ));
                }
            };
            match serde_json::from_slice::<RegisterOperationBatchPayload>(&body_bytes) {
                Ok(batch) => {
                    let default_db = batch.database.filter(|d| !d.is_empty()).or(query_db);
                    let mut registered = 0usize;
                    let mut skipped = 0usize;
                    for payload in batch.operations.into_iter().take(64) {
                        let target_db = payload
                            .database
                            .filter(|d| !d.is_empty())
                            .or_else(|| default_db.clone());
                        let Some(db_name) = target_db else {
                            skipped += 1;
                            continue;
                        };
                        let Some(observe) = observe_registry.get(&db_name) else {
                            skipped += 1;
                            continue;
                        };
                        observe.register_external_operation(
                            payload.trace_id,
                            payload.operation_name,
                            payload.service,
                            payload.scalar_values,
                        );
                        registered += 1;
                    }
                    Ok(json_resp_cors(
                        StatusCode::ACCEPTED,
                        serde_json::to_vec(&json!({
                            "registered": registered,
                            "skipped": skipped
                        }))
                        .unwrap_or_default(),
                        cors_origin.as_deref(),
                    ))
                }
                Err(e) => Ok(json_resp_cors(
                    StatusCode::BAD_REQUEST,
                    serde_json::to_vec(&json!({ "error": e.to_string() })).unwrap_or_default(),
                    cors_origin.as_deref(),
                )),
            }
        }

        _ => Ok(json_resp_cors(
            StatusCode::NOT_FOUND,
            serde_json::to_vec(&json!({ "error": "Not found" })).unwrap_or_default(),
            cors_origin.as_deref(),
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
    serve_all_routed_with_admin(
        wire_listener,
        admin_listener,
        rest_listener,
        router,
        observe_registry,
        catalog_registry,
        rest_targets,
        Arc::new(AdminSection::default()),
    )
    .await
}

/// Same as `serve_all_routed`, with explicit `AdminSection` configuration.
#[allow(clippy::too_many_arguments)]
pub async fn serve_all_routed_with_admin(
    wire_listener: TcpListener,
    admin_listener: TcpListener,
    rest_listener: Option<TcpListener>,
    router: Arc<PoolRouter>,
    observe_registry: ObserveRegistry,
    catalog_registry: CatalogRegistry,
    rest_targets: Arc<BTreeMap<String, RestDatabaseTarget>>,
    admin_cfg: Arc<AdminSection>,
) -> Result<()> {
    // 1. Spawn Admin HTTP Server (:6433)
    let admin_router = router.clone();
    let admin_obs = observe_registry.clone();
    let admin_cat = catalog_registry.clone();
    let admin_settings = admin_cfg.clone();
    tokio::spawn(async move {
        loop {
            if let Ok((stream, _)) = admin_listener.accept().await {
                let io = hyper_util::rt::TokioIo::new(stream);
                let r = admin_router.clone();
                let o = admin_obs.clone();
                let c = admin_cat.clone();
                let a = admin_settings.clone();
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(move |req| {
                        handle_admin_request_routed_with_config(
                            req,
                            r.clone(),
                            o.clone(),
                            c.clone(),
                            a.clone(),
                        )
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

        let acfg = AdminSection {
            admin_token: "super_secret_admin_tok".to_string(),
            ..Default::default()
        };
        let acfg_dbg = format!("{:?}", acfg);
        assert!(!acfg_dbg.contains("super_secret_admin_tok"));
        assert!(acfg_dbg.contains("[REDACTED]"));
    }

    #[test]
    fn test_admin_config_env_and_ui_quarantine() {
        let env = vec![
            (
                "SPECTRA_PG_ADMIN_TOKEN".to_string(),
                "tok-123".to_string(),
            ),
            ("SPECTRA_PG__ADMIN__ENABLE_UI".to_string(), "false".to_string()),
            (
                "SPECTRA_PG__ADMIN__ALLOW_WRITE_QUERIES".to_string(),
                "false".to_string(),
            ),
        ];
        let cfg = SpectraPgConfig::load_with_env(Some("/nonexistent.toml"), &[], &env).unwrap();
        assert_eq!(cfg.admin.admin_token, "tok-123");
        assert!(!cfg.admin.enable_ui);
        assert!(!cfg.admin.allow_write_queries);
        assert!(cfg.admin.enable_sql_runner);

        let ui_disabled = admin_ui::handle_dashboard(false);
        assert_eq!(ui_disabled.status(), StatusCode::NOT_FOUND);
        let ui_enabled = admin_ui::handle_dashboard(true);
        assert_eq!(ui_enabled.status(), StatusCode::OK);

        let filter = parse_query_filter(Some(
            "db=shop&q=alice%40example.com&app=web+api&user=app_rw&verb=SELECT&min_ms=12.5&errors_only=true&cache=miss&tx_id=42&trace_id=0195a0b1-c2d3&limit=50",
        ));
        assert_eq!(filter.q.as_deref(), Some("alice@example.com"));
        assert_eq!(filter.app.as_deref(), Some("web api"));
        assert_eq!(filter.user.as_deref(), Some("app_rw"));
        assert_eq!(filter.verb.as_deref(), Some("SELECT"));
        assert_eq!(filter.min_duration_us, Some(12_500));
        assert!(filter.errors_only);
        assert_eq!(filter.cache_hit, Some(false));
        assert_eq!(filter.tx_id, Some(42));
        assert_eq!(filter.trace_id.as_deref(), Some("0195a0b1-c2d3"));
        assert_eq!(filter.limit, 50);
    }

    #[test]
    fn test_observability_env_vars_and_cors_policy() {
        let env = vec![
            (
                "SPECTRA_PG__OBSERVABILITY__CAPTURE_MODE".to_string(),
                "slow_and_errors".to_string(),
            ),
            (
                "SPECTRA_PG__OBSERVABILITY__PARAM_CAPTURE_MODE".to_string(),
                "none".to_string(),
            ),
            (
                "SPECTRA_PG__OBSERVABILITY__MAX_PARAM_CAPTURE_MODE".to_string(),
                "safe".to_string(),
            ),
            (
                "SPECTRA_PG__OBSERVABILITY__MAX_BUFFER_BYTES".to_string(),
                "4194304".to_string(),
            ),
            (
                "SPECTRA_PG__OBSERVABILITY__RETENTION_SECS".to_string(),
                "900".to_string(),
            ),
            (
                "SPECTRA_PG__OBSERVABILITY__LOG_SINK__MODE".to_string(),
                "rotating_file".to_string(),
            ),
            (
                "SPECTRA_PG__OBSERVABILITY__LOG_SINK__FILTER".to_string(),
                "captured".to_string(),
            ),
            (
                "SPECTRA_PG__OBSERVABILITY__LOG_SINK__FILE_PATH".to_string(),
                "/var/log/spectrapg/queries-{db}.jsonl".to_string(),
            ),
            (
                "SPECTRA_PG__OBSERVABILITY__LOG_SINK__MAX_FILE_BYTES".to_string(),
                "10485760".to_string(),
            ),
            (
                "SPECTRA_PG__OBSERVABILITY__LOG_SINK__MAX_FILES".to_string(),
                "3".to_string(),
            ),
            (
                "SPECTRA_PG__ADMIN__CORS_ALLOWED_ORIGINS".to_string(),
                "https://admin.internal, https://ops.internal".to_string(),
            ),
            (
                "SPECTRA_PG__ADMIN__REQUIRE_AUTH_FOR_METRICS".to_string(),
                "true".to_string(),
            ),
        ];

        let cfg = SpectraPgConfig::load_with_env(Some("/nonexistent.toml"), &[], &env).unwrap();
        assert_eq!(cfg.observability.capture_mode, QueryCaptureMode::SlowAndErrors);
        assert_eq!(cfg.observability.param_capture_mode, ParamCaptureMode::None);
        assert_eq!(
            cfg.observability.max_param_capture_mode,
            ParamCaptureMode::Safe
        );
        assert_eq!(cfg.observability.max_buffer_bytes, 4_194_304);
        assert_eq!(cfg.observability.retention_secs, 900);
        assert_eq!(cfg.observability.log_sink.mode, LogSinkMode::RotatingFile);
        assert_eq!(cfg.observability.log_sink.filter, LogSinkFilter::Captured);
        assert_eq!(
            cfg.observability.log_sink.file_path,
            "/var/log/spectrapg/queries-{db}.jsonl"
        );
        assert_eq!(cfg.observability.log_sink.max_file_bytes, 10_485_760);
        assert_eq!(cfg.observability.log_sink.max_files, 3);
        assert!(cfg.admin.require_auth_for_metrics);

        // Default CORS policy (empty allowlist) must NOT emit Access-Control-Allow-Origin
        assert_eq!(resolve_cors_origin(Some("https://evil.example"), &[]), None);
        let default_resp = json_resp_cors(StatusCode::OK, b"{}".to_vec(), None);
        assert!(default_resp.headers().get("access-control-allow-origin").is_none());

        // Configured allowlist only reflects exact matches
        assert_eq!(
            resolve_cors_origin(Some("https://admin.internal"), &cfg.admin.cors_allowed_origins),
            Some("https://admin.internal".to_string())
        );
        assert_eq!(
            resolve_cors_origin(Some("https://evil.example"), &cfg.admin.cors_allowed_origins),
            None
        );
    }

    #[test]
    fn test_spectrapg_capabilities_reflects_sql_runner_and_ha_flags() {
        let mut admin = AdminSection::default();
        admin.enable_sql_runner = true;
        let caps = spectrapg_capabilities(&admin, false);
        assert!(caps.contains(&"pools"));
        assert!(caps.contains(&"correlate"));
        assert!(caps.contains(&"sql_runner"));
        assert!(!caps.contains(&"ha"));

        let caps_ha = spectrapg_capabilities(&admin, true);
        assert!(caps_ha.contains(&"ha"));

        admin.enable_sql_runner = false;
        let caps_no_runner = spectrapg_capabilities(&admin, false);
        assert!(caps_no_runner.contains(&"pools"));
        assert!(!caps_no_runner.contains(&"sql_runner"));
    }

    #[test]
    fn test_ha_config_12factor_env_and_validation() {
        let env = vec![
            ("SPECTRA_PG__DATABASES__APP__HA__MODE".to_string(), "patroni".to_string()),
            (
                "SPECTRA_PG__DATABASES__APP__HA__UPSTREAMS".to_string(),
                "postgresql://app:pw1@db-1.internal:5432/app,postgresql://app:pw1@db-2.internal:5432/app".to_string(),
            ),
            (
                "SPECTRA_PG__DATABASES__APP__HA__PATRONI_ENDPOINTS".to_string(),
                "http://db-1.internal:8008,http://db-2.internal:8008".to_string(),
            ),
            (
                "SPECTRA_PG__DATABASES__APP__HA__FAILOVER_HOLD_TIMEOUT_MS".to_string(),
                "7500".to_string(),
            ),
        ];
        let cfg = SpectraPgConfig::load_with_env(None, &[], &env).expect("valid HA env config");
        let resolved = cfg.resolve_databases().expect("resolve HA databases");
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].name, "app");
        let ha = resolved[0].ha_config.as_ref().expect("HA enabled");
        assert_eq!(ha.mode, HaMode::Patroni);
        assert_eq!(ha.upstreams.len(), 2);
        assert_eq!(ha.patroni_endpoints.len(), 2);
        assert_eq!(ha.failover_hold_timeout_ms, 7500);

        // Single-endpoint sql_probe via env (Aurora/RDS/Cloud SQL DNS-rebind)
        let sql_env = vec![
            ("SPECTRA_PG__DATABASES__CLOUD__HA__MODE".to_string(), "sql_probe".to_string()),
            (
                "SPECTRA_PG__DATABASES__CLOUD__HA__UPSTREAMS".to_string(),
                "postgresql://app:pw@writer.cluster.internal:5432/cloud".to_string(),
            ),
        ];
        let sql_cfg = SpectraPgConfig::load_with_env(None, &[], &sql_env).expect("valid sql_probe");
        let sql_res = sql_cfg.resolve_databases().unwrap();
        assert_eq!(sql_res[0].ha_config.as_ref().unwrap().mode, HaMode::SqlProbe);
    }
}
