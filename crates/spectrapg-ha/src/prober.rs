use crate::config::{HaConfig, HaMode, redact_url_credentials};
use crate::types::NodeRole;
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use bytes::Bytes;
use http::Request;
use http_body_util::{BodyExt, Empty};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use std::time::{Duration, Instant};
use tokio::net::TcpStream;

/// Raw outcome of probing a single candidate node.
#[derive(Debug, Clone)]
pub struct NodeProbeResult {
    pub index: usize,
    pub role: NodeRole,
    pub rtt_ms: Option<u64>,
    pub patroni_state: Option<String>,
    pub timeline: Option<u64>,
}

/// Pluggable topology prober for discovering Primary/Replica roles and verifying writability.
#[async_trait]
pub trait TopologyProber: Send + Sync {
    /// Probes all configured candidate upstreams concurrently.
    async fn probe_all(&self) -> Vec<NodeProbeResult>;

    /// Double-verifies via direct PostgreSQL handshake that `upstream_url` is genuinely writable
    /// (`pg_is_in_recovery() == false` and `transaction_read_only == "off"`).
    async fn verify_writable_primary(&self, upstream_url: &str) -> Result<bool>;
}

/// Permissively deserializes Patroni's `lag` field, which may be an integer (`0`, `1024`),
/// a numeric string, `null`, or `"unknown"` while a standby is initializing. Never fails the
/// parent `PatroniBody` parse so `state` and `timeline` are always preserved.
fn deserialize_optional_lag<'de, D>(deserializer: D) -> std::result::Result<Option<u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt = Option::<serde_json::Value>::deserialize(deserializer)?;
    let Some(val) = opt else {
        return Ok(None);
    };
    match val {
        serde_json::Value::Number(n) => Ok(n.as_u64().or_else(|| {
            n.as_i64().and_then(|v| if v >= 0 { Some(v as u64) } else { None })
        })),
        serde_json::Value::String(s) => Ok(s.trim().parse::<u64>().ok()),
        _ => Ok(None),
    }
}

/// Optional Patroni JSON response subset returned by `/primary` and `/replica`.
#[derive(Debug, Deserialize)]
struct PatroniBody {
    #[serde(default)]
    state: Option<String>,
    #[serde(default)]
    timeline: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_optional_lag")]
    lag: Option<u64>,
}

/// Generic HTTP `200`/`503` role prober (with `HttpRoleProber::patroni(...)` preset).
///
/// Uses `hyper::client::conn::http1` over plaintext `TcpStream` (intended for private VPC,
/// WireGuard, or loopback sidecar networks) so `SpectraPG` needs zero heavy HTTP/TLS client
/// dependencies like `reqwest`.
pub struct HttpRoleProber {
    endpoints: Vec<String>,
    auth_header: String,
    primary_path: String,
    replica_path: String,
    replica_lag_query_param: Option<String>,
    max_replica_lag_bytes: u64,
    probe_timeout: Duration,
}

impl HttpRoleProber {
    pub fn from_config(cfg: &HaConfig) -> Self {
        let primary_path = normalize_path(&cfg.http_primary_path, "/primary");
        let replica_path = normalize_path(&cfg.http_replica_path, "/replica");
        let replica_lag_query_param = cfg
            .effective_replica_lag_query_param()
            .map(|s| s.to_string());
        Self {
            endpoints: cfg.patroni_endpoints.clone(),
            auth_header: cfg.patroni_auth_header.clone(),
            primary_path,
            replica_path,
            replica_lag_query_param,
            max_replica_lag_bytes: cfg.max_replica_lag_bytes,
            probe_timeout: Duration::from_millis(cfg.probe_timeout_ms.max(50)),
        }
    }

    /// Zero-config Patroni preset (`:8008/primary` and `:8008/replica?lag=<bytes>`).
    pub fn patroni(
        endpoints: Vec<String>,
        auth_header: String,
        max_replica_lag_bytes: u64,
        probe_timeout: Duration,
    ) -> Self {
        Self {
            endpoints,
            auth_header,
            primary_path: "/primary".to_string(),
            replica_path: "/replica".to_string(),
            replica_lag_query_param: Some("lag".to_string()),
            max_replica_lag_bytes,
            probe_timeout,
        }
    }

    async fn http_get(&self, base_url: &str, path_and_query: &str) -> Result<(u16, Bytes)> {
        let trimmed = base_url.trim().trim_end_matches('/');
        let without_scheme = trimmed
            .strip_prefix("http://")
            .ok_or_else(|| anyhow!("HTTP probe endpoint must start with http://: {}", trimmed))?;
        let (host_port_raw, base_path) = match without_scheme.split_once('/') {
            Some((hp, rest)) => (hp, format!("/{}", rest.trim_end_matches('/'))),
            None => (without_scheme, String::new()),
        };
        let connect_addr = if host_port_raw.contains(':') {
            host_port_raw.to_string()
        } else {
            format!("{}:80", host_port_raw)
        };
        let full_path = if base_path.is_empty() {
            path_and_query.to_string()
        } else {
            format!("{}{}", base_path, path_and_query)
        };

        let fut = async {
            let stream = TcpStream::connect(&connect_addr).await?;
            let _ = stream.set_nodelay(true);
            let io = TokioIo::new(stream);
            let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await?;
            tokio::spawn(async move {
                let _ = conn.await;
            });

            let mut req_builder = Request::builder()
                .method("GET")
                .uri(&full_path)
                .header("host", host_port_raw)
                .header("user-agent", "spectrapg-ha/1")
                .header("connection", "close");
            if !self.auth_header.is_empty() {
                req_builder = req_builder.header("authorization", &self.auth_header);
            }
            let req = req_builder.body(Empty::<Bytes>::new())?;
            let resp = sender.send_request(req).await?;
            let status = resp.status().as_u16();
            let body = resp.into_body().collect().await?.to_bytes();
            Ok::<(u16, Bytes), anyhow::Error>((status, body))
        };

        tokio::time::timeout(self.probe_timeout, fut)
            .await
            .map_err(|_| anyhow!("HTTP probe timed out after {}ms", self.probe_timeout.as_millis()))?
    }

    async fn probe_one(&self, index: usize, base_url: &str) -> NodeProbeResult {
        let start = Instant::now();

        // 1. Check Primary endpoint
        match self.http_get(base_url, &self.primary_path).await {
            Ok((status, body)) if status == 200 => {
                let rtt_ms = Some(start.elapsed().as_millis() as u64);
                let parsed = serde_json::from_slice::<PatroniBody>(&body).ok();
                return NodeProbeResult {
                    index,
                    role: NodeRole::Primary,
                    rtt_ms,
                    patroni_state: parsed.as_ref().and_then(|p| p.state.clone()),
                    timeline: parsed.as_ref().and_then(|p| p.timeline),
                };
            }
            Ok((primary_status, _)) => {
                // Not primary (typically 503); check replica endpoint if configured
                if !self.replica_path.is_empty() {
                    let replica_uri = match &self.replica_lag_query_param {
                        Some(param) => {
                            format!("{}?{}={}", self.replica_path, param, self.max_replica_lag_bytes)
                        }
                        None => self.replica_path.clone(),
                    };
                    if let Ok((r_status, r_body)) = self.http_get(base_url, &replica_uri).await {
                        let rtt_ms = Some(start.elapsed().as_millis() as u64);
                        let parsed = serde_json::from_slice::<PatroniBody>(&r_body).ok();
                        if r_status == 200 {
                            return NodeProbeResult {
                                index,
                                role: NodeRole::Replica {
                                    lag_bytes: parsed.as_ref().and_then(|p| p.lag),
                                },
                                rtt_ms,
                                patroni_state: parsed.as_ref().and_then(|p| p.state.clone()),
                                timeline: parsed.as_ref().and_then(|p| p.timeline),
                            };
                        }
                        return NodeProbeResult {
                            index,
                            role: NodeRole::Unreachable {
                                reason: format!(
                                    "primary HTTP {}, replica HTTP {}",
                                    primary_status, r_status
                                ),
                            },
                            rtt_ms,
                            patroni_state: parsed.as_ref().and_then(|p| p.state.clone()),
                            timeline: parsed.as_ref().and_then(|p| p.timeline),
                        };
                    }
                }
                NodeProbeResult {
                    index,
                    role: NodeRole::Unreachable {
                        reason: format!("primary endpoint returned HTTP {}", primary_status),
                    },
                    rtt_ms: Some(start.elapsed().as_millis() as u64),
                    patroni_state: None,
                    timeline: None,
                }
            }
            Err(e) => NodeProbeResult {
                index,
                role: NodeRole::Unreachable {
                    reason: e.to_string(),
                },
                rtt_ms: None,
                patroni_state: None,
                timeline: None,
            },
        }
    }
}

#[async_trait]
impl TopologyProber for HttpRoleProber {
    async fn probe_all(&self) -> Vec<NodeProbeResult> {
        let mut results = Vec::with_capacity(self.endpoints.len());
        let mut set = tokio::task::JoinSet::new();
        for (idx, ep) in self.endpoints.iter().cloned().enumerate() {
            let auth = self.auth_header.clone();
            let p_path = self.primary_path.clone();
            let r_path = self.replica_path.clone();
            let lag_param = self.replica_lag_query_param.clone();
            let max_lag = self.max_replica_lag_bytes;
            let timeout = self.probe_timeout;
            set.spawn(async move {
                let single = HttpRoleProber {
                    endpoints: vec![],
                    auth_header: auth,
                    primary_path: p_path,
                    replica_path: r_path,
                    replica_lag_query_param: lag_param,
                    max_replica_lag_bytes: max_lag,
                    probe_timeout: timeout,
                };
                single.probe_one(idx, &ep).await
            });
        }
        while let Some(res) = set.join_next().await {
            if let Ok(r) = res {
                results.push(r);
            }
        }
        results.sort_by_key(|r| r.index);
        results
    }

    async fn verify_writable_primary(&self, upstream_url: &str) -> Result<bool> {
        verify_pg_writable(upstream_url, self.probe_timeout).await
    }
}

/// Native PostgreSQL SQL prober (`SELECT pg_is_in_recovery(), current_setting('transaction_read_only'), ...`).
///
/// Works with CloudNativePG, `repmgr`, `pg_auto_failover`, Stolon, Fly.io Postgres, vanilla streaming
/// replication, and single-endpoint managed cloud PostgreSQL (AWS Aurora/RDS, Cloud SQL, AlloyDB).
pub struct SqlRoleProber {
    upstreams: Vec<String>,
    probe_timeout: Duration,
}

impl SqlRoleProber {
    pub fn from_config(cfg: &HaConfig) -> Self {
        Self {
            upstreams: cfg.upstreams.clone(),
            probe_timeout: Duration::from_millis(cfg.probe_timeout_ms.max(50)),
        }
    }

    async fn probe_one(index: usize, url: &str, timeout: Duration) -> NodeProbeResult {
        let start = Instant::now();
        let fut = async {
            let (client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls).await?;
            let conn_task = tokio::spawn(async move {
                let _ = connection.await;
            });
            let row = client
                .query_one(
                    "SELECT pg_is_in_recovery(), \
                            current_setting('transaction_read_only'), \
                            CASE WHEN pg_is_in_recovery() \
                                 THEN COALESCE(pg_wal_lsn_diff(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn()), 0)::BIGINT \
                                 ELSE 0::BIGINT \
                            END",
                    &[],
                )
                .await?;
            let in_recovery: bool = row.get(0);
            let tx_ro: String = row.get(1);
            let lag: i64 = row.get(2);
            drop(client);
            conn_task.abort();
            Ok::<(bool, String, i64), anyhow::Error>((in_recovery, tx_ro, lag))
        };

        match tokio::time::timeout(timeout, fut).await {
            Ok(Ok((in_recovery, tx_ro, lag))) => {
                let rtt_ms = Some(start.elapsed().as_millis() as u64);
                if !in_recovery && !tx_ro.eq_ignore_ascii_case("on") {
                    NodeProbeResult {
                        index,
                        role: NodeRole::Primary,
                        rtt_ms,
                        patroni_state: Some("running".to_string()),
                        timeline: None,
                    }
                } else {
                    NodeProbeResult {
                        index,
                        role: NodeRole::Replica {
                            lag_bytes: Some(lag.max(0) as u64),
                        },
                        rtt_ms,
                        patroni_state: Some(if in_recovery {
                            "streaming".to_string()
                        } else {
                            "read_only".to_string()
                        }),
                        timeline: None,
                    }
                }
            }
            Ok(Err(e)) => NodeProbeResult {
                index,
                role: NodeRole::Unreachable {
                    reason: format!(
                        "SQL probe failed for {}: {}",
                        redact_url_credentials(url),
                        e
                    ),
                },
                rtt_ms: None,
                patroni_state: None,
                timeline: None,
            },
            Err(_) => NodeProbeResult {
                index,
                role: NodeRole::Unreachable {
                    reason: format!("SQL probe timed out after {}ms", timeout.as_millis()),
                },
                rtt_ms: None,
                patroni_state: None,
                timeline: None,
            },
        }
    }
}

#[async_trait]
impl TopologyProber for SqlRoleProber {
    async fn probe_all(&self) -> Vec<NodeProbeResult> {
        let mut set = tokio::task::JoinSet::new();
        for (idx, url) in self.upstreams.iter().cloned().enumerate() {
            let timeout = self.probe_timeout;
            set.spawn(async move { Self::probe_one(idx, &url, timeout).await });
        }
        let mut results = Vec::with_capacity(self.upstreams.len());
        while let Some(res) = set.join_next().await {
            if let Ok(r) = res {
                results.push(r);
            }
        }
        results.sort_by_key(|r| r.index);
        results
    }

    async fn verify_writable_primary(&self, upstream_url: &str) -> Result<bool> {
        verify_pg_writable(upstream_url, self.probe_timeout).await
    }
}

/// Direct PostgreSQL writability check: returns `Ok(true)` iff `pg_is_in_recovery() == false`
/// AND `current_setting('transaction_read_only') != 'on'`.
pub async fn verify_pg_writable(upstream_url: &str, timeout: Duration) -> Result<bool> {
    let fut = async {
        let (client, connection) =
            tokio_postgres::connect(upstream_url, tokio_postgres::NoTls).await?;
        let conn_task = tokio::spawn(async move {
            let _ = connection.await;
        });
        let row = client
            .query_one(
                "SELECT pg_is_in_recovery(), current_setting('transaction_read_only')",
                &[],
            )
            .await?;
        let in_recovery: bool = row.get(0);
        let tx_ro: String = row.get(1);
        drop(client);
        conn_task.abort();
        Ok::<bool, anyhow::Error>(!in_recovery && !tx_ro.eq_ignore_ascii_case("on"))
    };

    tokio::time::timeout(timeout, fut)
        .await
        .map_err(|_| {
            anyhow!(
                "Primary writability check timed out after {}ms for {}",
                timeout.as_millis(),
                redact_url_credentials(upstream_url)
            )
        })?
}

/// Builds the appropriate `TopologyProber` for an enabled `HaConfig`.
pub fn build_prober(cfg: &HaConfig) -> Result<std::sync::Arc<dyn TopologyProber>> {
    match cfg.mode {
        HaMode::Patroni | HaMode::HttpProbe => {
            Ok(std::sync::Arc::new(HttpRoleProber::from_config(cfg)))
        }
        HaMode::SqlProbe => Ok(std::sync::Arc::new(SqlRoleProber::from_config(cfg))),
        HaMode::Disabled => Err(anyhow!("Cannot build TopologyProber when ha.mode is disabled")),
    }
}

fn normalize_path(raw: &str, fallback: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        fallback.to_string()
    } else if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{}", trimmed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn patroni_body_permissive_lag_deserialization() {
        let numeric: PatroniBody =
            serde_json::from_str(r#"{"state":"running","timeline":3,"lag":4096}"#).unwrap();
        assert_eq!(numeric.state.as_deref(), Some("running"));
        assert_eq!(numeric.timeline, Some(3));
        assert_eq!(numeric.lag, Some(4096));

        let unknown: PatroniBody =
            serde_json::from_str(r#"{"state":"starting","timeline":3,"lag":"unknown"}"#).unwrap();
        assert_eq!(unknown.state.as_deref(), Some("starting"));
        assert_eq!(unknown.timeline, Some(3));
        assert_eq!(unknown.lag, None);

        let string_num: PatroniBody =
            serde_json::from_str(r#"{"state":"streaming","timeline":4,"lag":"512"}"#).unwrap();
        assert_eq!(string_num.lag, Some(512));

        let null_lag: PatroniBody =
            serde_json::from_str(r#"{"state":"running","timeline":2,"lag":null}"#).unwrap();
        assert_eq!(null_lag.state.as_deref(), Some("running"));
        assert_eq!(null_lag.lag, None);

        let omitted: PatroniBody = serde_json::from_str(r#"{"state":"running"}"#).unwrap();
        assert_eq!(omitted.state.as_deref(), Some("running"));
        assert_eq!(omitted.lag, None);
    }
}
