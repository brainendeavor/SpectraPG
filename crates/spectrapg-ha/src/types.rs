use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Observed role of a single candidate PostgreSQL upstream node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum NodeRole {
    Primary,
    Replica { lag_bytes: Option<u64> },
    Unreachable { reason: String },
}

impl NodeRole {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::Replica { .. } => "replica",
            Self::Unreachable { .. } => "unreachable",
        }
    }

    pub fn is_up(&self) -> bool {
        !matches!(self, Self::Unreachable { .. })
    }

    pub fn lag_bytes(&self) -> Option<u64> {
        match self {
            Self::Replica { lag_bytes } => *lag_bytes,
            _ => None,
        }
    }
}

/// Health and metadata snapshot for a single candidate upstream node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeHealth {
    pub index: usize,
    /// `host:port` identifier (never contains credentials).
    pub node: String,
    /// Redacted PostgreSQL URL (`postgresql://user:[REDACTED]@host:port/db`).
    pub endpoint: String,
    pub role: NodeRole,
    pub last_checked_at_ms: u64,
    pub rtt_ms: Option<u64>,
    pub patroni_state: Option<String>,
    pub timeline: Option<u64>,
    pub consecutive_failures: u32,
}

/// Cluster-level HA routing state machine for a single database slice.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum HaState {
    Healthy {
        primary_idx: usize,
        generation: u64,
    },
    Switching {
        started_at_ms: u64,
        previous_primary_idx: Option<usize>,
        generation: u64,
    },
    DegradedNoPrimary {
        since_ms: u64,
        generation: u64,
    },
}

impl HaState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Healthy { .. } => "healthy",
            Self::Switching { .. } => "switching",
            Self::DegradedNoPrimary { .. } => "degraded",
        }
    }

    pub fn metric_value(&self) -> u8 {
        match self {
            Self::Healthy { .. } => 0,
            Self::Switching { .. } => 1,
            Self::DegradedNoPrimary { .. } => 2,
        }
    }

    pub fn generation(&self) -> u64 {
        match self {
            Self::Healthy { generation, .. }
            | Self::Switching { generation, .. }
            | Self::DegradedNoPrimary { generation, .. } => *generation,
        }
    }

    pub fn primary_idx(&self) -> Option<usize> {
        match self {
            Self::Healthy { primary_idx, .. } => Some(*primary_idx),
            _ => None,
        }
    }
}

/// Reason a failover or switchover was initiated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailoverReason {
    PatroniChange,
    HttpProbeChange,
    SqlProbeChange,
    SqlState25006,
    SqlState57P01,
    TcpError,
    ManualReprobe,
}

impl FailoverReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::PatroniChange => "patroni_change",
            Self::HttpProbeChange => "http_probe_change",
            Self::SqlProbeChange => "sql_probe_change",
            Self::SqlState25006 => "sqlstate_25006",
            Self::SqlState57P01 => "sqlstate_57p01",
            Self::TcpError => "tcp_error",
            Self::ManualReprobe => "manual_reprobe",
        }
    }
}

/// Immutable active primary target stored in `ArcSwap` for lock-free hot-path loads.
#[derive(Clone)]
pub struct ActiveUpstream {
    pub index: usize,
    pub generation: u64,
    pub url: String,
    pub host_port: String,
}

impl std::fmt::Debug for ActiveUpstream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActiveUpstream")
            .field("index", &self.index)
            .field("generation", &self.generation)
            .field("url", &crate::config::redact_url_credentials(&self.url))
            .field("host_port", &self.host_port)
            .finish()
    }
}

/// Serializable snapshot returned by `GET /api/v1/ha?db=<name>` and `SHOW HA`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopologySnapshot {
    pub database: String,
    pub mode: String,
    pub ha_state: HaState,
    pub active_primary: Option<String>,
    pub active_primary_index: Option<usize>,
    pub upstream_generation: u64,
    pub switchover_count: u64,
    pub last_switchover_ms: Option<u64>,
    pub held_transactions: usize,
    pub split_brain_rejections: u64,
    pub nodes: Vec<NodeHealth>,
}

/// Typed error returned by `HaCoordinator::wait_for_healthy_primary`.
#[derive(Debug, Error)]
pub enum HaWaitError {
    #[error("SpectraPG HA: no writable primary available within failover timeout ({timeout_ms}ms)")]
    FailoverTimeout { timeout_ms: u64 },
    #[error("SpectraPG HA coordinator shut down")]
    CoordinatorClosed,
}
