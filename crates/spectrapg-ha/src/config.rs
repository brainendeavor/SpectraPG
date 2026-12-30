use anyhow::{Result, anyhow};
use serde::{Deserialize, Serialize};
use spectrapg_diagnostics::PG_HA_0001;

/// High-availability upstream discovery mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HaMode {
    /// HA disabled (single static upstream URL, zero HA overhead).
    #[default]
    Disabled,
    /// Patroni REST API preset (`:8008/primary` and `:8008/replica?lag=<bytes>`).
    Patroni,
    /// Generic HTTP `200`/`503` role sidecar prober with configurable paths.
    HttpProbe,
    /// Native PostgreSQL SQL prober (`SELECT pg_is_in_recovery(), current_setting('transaction_read_only')`).
    /// Supports both multi-node discovery (`>= 2` upstreams) and single-endpoint DNS-rebind (`== 1` upstream).
    SqlProbe,
}

impl HaMode {
    pub fn from_str_lossy(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "disabled" | "off" | "none" | "" => Some(Self::Disabled),
            "patroni" => Some(Self::Patroni),
            "http_probe" | "http-probe" | "http" => Some(Self::HttpProbe),
            "sql_probe" | "sql-probe" | "sql" => Some(Self::SqlProbe),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Patroni => "patroni",
            Self::HttpProbe => "http_probe",
            Self::SqlProbe => "sql_probe",
        }
    }

    pub fn is_enabled(&self) -> bool {
        !matches!(self, Self::Disabled)
    }
}

fn default_probe_interval_ms() -> u64 {
    500
}

fn default_probe_timeout_ms() -> u64 {
    1_000
}

fn default_failover_hold_timeout_ms() -> u64 {
    10_000
}

fn default_unhealthy_threshold() -> u32 {
    2
}

fn default_max_replica_lag_bytes() -> u64 {
    1_048_576
}

fn default_http_primary_path() -> String {
    "/primary".to_string()
}

fn default_http_replica_path() -> String {
    "/replica".to_string()
}

/// Per-database isolated High-Availability upstream routing configuration.
#[derive(Clone, Serialize, Deserialize)]
pub struct HaConfig {
    #[serde(default)]
    pub mode: HaMode,

    /// Candidate PostgreSQL upstream URLs (order = initial tie-break preference).
    #[serde(default)]
    pub upstreams: Vec<String>,

    /// HTTP role-probe base URLs matching `upstreams` 1:1 (e.g. `http://db-1.internal:8008`).
    /// Accepts both `patroni_endpoints` and `http_endpoints` in TOML/JSON.
    #[serde(default, alias = "http_endpoints")]
    pub patroni_endpoints: Vec<String>,

    /// Optional `Authorization` header value for secured Patroni/HTTP probe endpoints.
    /// Accepts both `patroni_auth_header` and `http_auth_header` in TOML/JSON.
    #[serde(default, alias = "http_auth_header")]
    pub patroni_auth_header: String,

    /// HTTP path returning `200` when the node is the writable Primary (default `"/primary"`).
    #[serde(default = "default_http_primary_path")]
    pub http_primary_path: String,

    /// HTTP path returning `200` when the node is an eligible Replica (default `"/replica"`).
    #[serde(default = "default_http_replica_path")]
    pub http_replica_path: String,

    /// Optional query parameter name appended to `http_replica_path` with `max_replica_lag_bytes`
    /// (e.g. `Some("lag")` -> `/replica?lag=1048576`). Automatically defaults to `Some("lag")`
    /// in `HaMode::Patroni` if unset.
    #[serde(default)]
    pub http_replica_lag_query_param: Option<String>,

    /// Background topology poll interval in milliseconds (default `500`).
    #[serde(default = "default_probe_interval_ms")]
    pub probe_interval_ms: u64,

    /// Per-probe HTTP/SQL timeout in milliseconds (default `1000`).
    #[serde(default = "default_probe_timeout_ms")]
    pub probe_timeout_ms: u64,

    /// Maximum time (ms) to hold queued incoming transactions while switching to a new Primary (default `10000`).
    #[serde(default = "default_failover_hold_timeout_ms")]
    pub failover_hold_timeout_ms: u64,

    /// Minimum consecutive probe failures before triggering failover on background poll (default `2`).
    #[serde(default = "default_unhealthy_threshold")]
    pub unhealthy_threshold: u32,

    /// Optional Phase 2: route explicit read-only traffic to healthy lag-bounded replicas (default `false`).
    #[serde(default)]
    pub read_replica_routing: bool,

    /// Maximum replication lag (bytes) tolerated for a replica to be considered eligible (default `1 MiB`).
    #[serde(default = "default_max_replica_lag_bytes")]
    pub max_replica_lag_bytes: u64,
}

impl Default for HaConfig {
    fn default() -> Self {
        Self {
            mode: HaMode::Disabled,
            upstreams: Vec::new(),
            patroni_endpoints: Vec::new(),
            patroni_auth_header: String::new(),
            http_primary_path: default_http_primary_path(),
            http_replica_path: default_http_replica_path(),
            http_replica_lag_query_param: None,
            probe_interval_ms: default_probe_interval_ms(),
            probe_timeout_ms: default_probe_timeout_ms(),
            failover_hold_timeout_ms: default_failover_hold_timeout_ms(),
            unhealthy_threshold: default_unhealthy_threshold(),
            read_replica_routing: false,
            max_replica_lag_bytes: default_max_replica_lag_bytes(),
        }
    }
}

impl std::fmt::Debug for HaConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let redacted_upstreams: Vec<String> = self
            .upstreams
            .iter()
            .map(|u| redact_url_credentials(u))
            .collect();
        f.debug_struct("HaConfig")
            .field("mode", &self.mode)
            .field("upstreams", &redacted_upstreams)
            .field("patroni_endpoints", &self.patroni_endpoints)
            .field(
                "patroni_auth_header",
                &if self.patroni_auth_header.is_empty() {
                    ""
                } else {
                    "[REDACTED]"
                },
            )
            .field("http_primary_path", &self.http_primary_path)
            .field("http_replica_path", &self.http_replica_path)
            .field(
                "http_replica_lag_query_param",
                &self.http_replica_lag_query_param,
            )
            .field("probe_interval_ms", &self.probe_interval_ms)
            .field("probe_timeout_ms", &self.probe_timeout_ms)
            .field("failover_hold_timeout_ms", &self.failover_hold_timeout_ms)
            .field("unhealthy_threshold", &self.unhealthy_threshold)
            .field("read_replica_routing", &self.read_replica_routing)
            .field("max_replica_lag_bytes", &self.max_replica_lag_bytes)
            .finish()
    }
}

impl HaConfig {
    pub fn is_enabled(&self) -> bool {
        self.mode.is_enabled()
    }

    /// Returns the effective replica lag query parameter (defaults to `Some("lag")` for `HaMode::Patroni`).
    pub fn effective_replica_lag_query_param(&self) -> Option<&str> {
        match (&self.http_replica_lag_query_param, self.mode) {
            (Some(p), _) if !p.trim().is_empty() => Some(p.as_str()),
            (None, HaMode::Patroni) => Some("lag"),
            _ => None,
        }
    }

    /// Startup fail-fast validation enforcing `PG-HA-0001`.
    pub fn validate(&self, db_name: &str) -> Result<()> {
        if !self.is_enabled() {
            return Ok(());
        }

        match self.mode {
            HaMode::Disabled => return Ok(()),
            HaMode::Patroni | HaMode::HttpProbe => {
                if self.upstreams.len() < 2 {
                    return Err(anyhow!(PG_HA_0001.format_cli(format!(
                        "Database '{}' with ha.mode='{}' requires at least 2 upstreams (found {})",
                        db_name,
                        self.mode.as_str(),
                        self.upstreams.len()
                    ))));
                }
                if self.patroni_endpoints.len() != self.upstreams.len() {
                    return Err(anyhow!(PG_HA_0001.format_cli(format!(
                        "Database '{}' with ha.mode='{}' requires patroni_endpoints/http_endpoints count ({}) to match upstreams count ({})",
                        db_name,
                        self.mode.as_str(),
                        self.patroni_endpoints.len(),
                        self.upstreams.len()
                    ))));
                }
                if self.http_primary_path.trim().is_empty() {
                    return Err(anyhow!(PG_HA_0001.format_cli(format!(
                        "Database '{}' has empty http_primary_path",
                        db_name
                    ))));
                }
                for (i, ep) in self.patroni_endpoints.iter().enumerate() {
                    let trimmed = ep.trim();
                    if !trimmed.starts_with("http://") {
                        return Err(anyhow!(PG_HA_0001.format_cli(format!(
                            "Database '{}' endpoint[{}] '{}' must start with http://",
                            db_name, i, trimmed
                        ))));
                    }
                    let host_port = trimmed.trim_start_matches("http://");
                    if host_port.is_empty() || host_port.starts_with('/') {
                        return Err(anyhow!(PG_HA_0001.format_cli(format!(
                            "Database '{}' endpoint[{}] '{}' is missing a host",
                            db_name, i, trimmed
                        ))));
                    }
                }
            }
            HaMode::SqlProbe => {
                if self.upstreams.is_empty() {
                    return Err(anyhow!(PG_HA_0001.format_cli(format!(
                        "Database '{}' with ha.mode='sql_probe' requires at least 1 upstream URL",
                        db_name
                    ))));
                }
            }
        }

        for (i, url) in self.upstreams.iter().enumerate() {
            let trimmed = url.trim();
            if !(trimmed.starts_with("postgresql://") || trimmed.starts_with("postgres://")) {
                return Err(anyhow!(PG_HA_0001.format_cli(format!(
                    "Database '{}' upstreams[{}] '{}' must start with postgresql:// or postgres://",
                    db_name,
                    i,
                    redact_url_credentials(trimmed)
                ))));
            }
        }

        if self.probe_interval_ms == 0 {
            return Err(anyhow!(PG_HA_0001.format_cli(format!(
                "Database '{}' ha.probe_interval_ms must be > 0",
                db_name
            ))));
        }
        if self.probe_timeout_ms == 0 {
            return Err(anyhow!(PG_HA_0001.format_cli(format!(
                "Database '{}' ha.probe_timeout_ms must be > 0",
                db_name
            ))));
        }
        if self.failover_hold_timeout_ms == 0 {
            return Err(anyhow!(PG_HA_0001.format_cli(format!(
                "Database '{}' ha.failover_hold_timeout_ms must be > 0",
                db_name
            ))));
        }
        if self.unhealthy_threshold == 0 {
            return Err(anyhow!(PG_HA_0001.format_cli(format!(
                "Database '{}' ha.unhealthy_threshold must be >= 1",
                db_name
            ))));
        }

        Ok(())
    }
}

/// Redacts password credentials from a PostgreSQL URL before logging or displaying.
pub fn redact_url_credentials(input: &str) -> String {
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

/// Extracts `host:port` (defaulting to `:5432`) from a PostgreSQL URL for display & metrics labels.
pub fn extract_host_port(url: &str) -> String {
    let rest = url
        .strip_prefix("postgresql://")
        .or_else(|| url.strip_prefix("postgres://"))
        .unwrap_or(url);
    let (host_and_auth, _) = rest.split_once('/').unwrap_or((rest, ""));
    let host_port = host_and_auth
        .rsplit_once('@')
        .map(|(_, hp)| hp)
        .unwrap_or(host_and_auth);
    if host_port.contains(':') {
        host_port.to_string()
    } else {
        format!("{}:5432", host_port)
    }
}
