use anyhow::{Context, Result};
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use serde::{Deserialize, Serialize};
use serde_json::json;
use spectrapg_catalog::CatalogCache;
use spectrapg_observe::{ObservabilityEngine, ObserveConfig};
use spectrapg_pool::{PoolConfig, PoolMode, TransactionPool};
use spectrapg_rest::{RestConfig, handle_rest_request};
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

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SpectraPgConfig {
    #[serde(default)]
    pub server: ServerSection,
    #[serde(default)]
    pub upstream: UpstreamSection,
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

        // Standard 12-factor environment overrides
        if let Ok(url) = std::env::var("SPECTRA_PG__UPSTREAM__URL")
            .or_else(|_| std::env::var("DATABASE_URL"))
        {
            if !url.is_empty() {
                cfg.upstream.url = url;
            }
        }
        if let Ok(listen) = std::env::var("SPECTRA_PG__SERVER__LISTEN_ADDR") {
            if !listen.is_empty() {
                cfg.server.listen_addr = listen;
            }
        }
        if let Ok(admin) = std::env::var("SPECTRA_PG__SERVER__ADMIN_ADDR") {
            if !admin.is_empty() {
                cfg.server.admin_addr = admin;
            }
        }
        if let Ok(rest) = std::env::var("SPECTRA_PG__SERVER__REST_ADDR") {
            if !rest.is_empty() {
                cfg.server.rest_addr = rest;
            }
        }

        // Zero-config CLI flag overrides (`--upstream`, `--listen`, `--admin`, `--rest`, `--pool-size`)
        let mut i = 0;
        while i < cli_args.len() {
            match cli_args[i].as_str() {
                "--upstream" | "-u" if i + 1 < cli_args.len() => {
                    cfg.upstream.url = cli_args[i + 1].clone();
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

        Ok(cfg)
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
}

#[derive(Deserialize)]
struct RegisterOperationPayload {
    trace_id: String,
    operation_name: String,
    #[serde(default = "default_service_name")]
    service: String,
    #[serde(default)]
    scalar_values: Vec<String>,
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
    <h2>Active N+1 Query Burst Alerts</h2>
    <table id="n1-table"><thead><tr><th>App</th><th>Statement Hash</th><th>Executions</th><th>Total Time</th><th>SQL & Recommendation</th></tr></thead><tbody></tbody></table>
  </div>
  <div class="panel">
    <h2>Live PGv3 Wire Query Waterfall</h2>
    <table id="q-table"><thead><tr><th>ID</th><th>App</th><th>Hash</th><th>Cache</th><th>Duration</th><th>Rows</th><th>Correlation</th><th>SQL</th></tr></thead><tbody></tbody></table>
  </div>
  <script>
    async function refresh() {
      const [pools, diag] = await Promise.all([
        fetch('/api/v1/pools').then(r => r.json()),
        fetch('/api/v1/diagnostics').then(r => r.json())
      ]);
      document.getElementById('stats').innerHTML = `
        <div class="stat"><div class="stat-label">Active / Idle Backends</div><div class="stat-val">${pools.active_backends} / ${pools.idle_backends}</div></div>
        <div class="stat"><div class="stat-label">Total Queries</div><div class="stat-val">${diag.total_queries}</div></div>
        <div class="stat"><div class="stat-label">Global Stmt Cache Hits</div><div class="stat-val">${diag.statement_cache_hits}</div></div>
        <div class="stat"><div class="stat-label">N+1 Burst Alerts</div><div class="stat-val" style="color:#f59e0b">${diag.n_plus_one_alerts.length}</div></div>
      `;
      document.querySelector('#n1-table tbody').innerHTML = diag.n_plus_one_alerts.map(a => `
        <tr><td>${a.application_name}</td><td>${a.statement_hash}</td><td><span class="badge badge-warn">${a.execution_count}x</span></td><td>${a.total_duration_us}µs</td><td><div>${a.sql_template}</div><div style="color:#38bdf8;margin-top:4px">${a.recommendation}</div></td></tr>
      `).join('') || '<tr><td colspan="5" style="color:#94a3b8">No N+1 query bursts detected.</td></tr>';
      document.querySelector('#q-table tbody').innerHTML = diag.recent_queries.slice(0, 25).map(q => `
        <tr><td>#${q.id}</td><td>${q.application_name}</td><td>${q.statement_hash}</td><td>${q.cache_hit ? '<span class="badge badge-ok">HIT</span>' : 'MISS'}</td><td>${q.duration_us}µs</td><td>${q.rows_returned}</td><td>${q.correlation ? q.correlation.operation_name : '-'}</td><td>${q.reconstructed_sql || q.sql}</td></tr>
      `).join('');
    }
    refresh();
    setInterval(refresh, 1500);
  </script>
</body>
</html>
"##;
