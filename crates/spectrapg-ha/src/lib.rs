pub mod config;
pub mod coordinator;
pub mod prober;
pub mod types;

pub use config::{HaConfig, HaMode, extract_host_port, redact_url_credentials};
pub use coordinator::HaCoordinator;
pub use prober::{HttpRoleProber, NodeProbeResult, SqlRoleProber, TopologyProber, build_prober, verify_pg_writable};
pub use types::{ActiveUpstream, FailoverReason, HaState, HaWaitError, NodeHealth, NodeRole, TopologySnapshot};

use parking_lot::RwLock;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Thread-safe, strictly isolated registry of per-database `HaCoordinator` instances.
#[derive(Clone, Default)]
pub struct HaRegistry {
    coordinators: Arc<RwLock<BTreeMap<String, Arc<HaCoordinator>>>>,
}

impl HaRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&self, db_name: impl Into<String>, coord: Arc<HaCoordinator>) {
        self.coordinators.write().insert(db_name.into(), coord);
    }

    pub fn get(&self, db_name: &str) -> Option<Arc<HaCoordinator>> {
        self.coordinators.read().get(db_name).cloned()
    }

    pub fn is_any_enabled(&self) -> bool {
        !self.coordinators.read().is_empty()
    }

    pub fn snapshots(&self) -> Vec<TopologySnapshot> {
        self.coordinators
            .read()
            .values()
            .map(|c| c.topology_snapshot())
            .collect()
    }

    pub fn render_all_prometheus_metrics(&self) -> String {
        let guard = self.coordinators.read();
        if guard.is_empty() {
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
        for coord in guard.values() {
            out.push_str(&coord.render_prometheus_metrics());
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use parking_lot::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct MockProber {
        roles: Mutex<Vec<NodeRole>>,
        writable_flags: Mutex<Vec<bool>>,
    }

    impl MockProber {
        fn new(roles: Vec<NodeRole>, writable_flags: Vec<bool>) -> Arc<Self> {
            Arc::new(Self {
                roles: Mutex::new(roles),
                writable_flags: Mutex::new(writable_flags),
            })
        }

        fn set_roles(&self, roles: Vec<NodeRole>) {
            *self.roles.lock() = roles;
        }

        fn set_writable(&self, flags: Vec<bool>) {
            *self.writable_flags.lock() = flags;
        }
    }

    #[async_trait]
    impl TopologyProber for MockProber {
        async fn probe_all(&self) -> Vec<NodeProbeResult> {
            let roles = self.roles.lock().clone();
            roles
                .into_iter()
                .enumerate()
                .map(|(i, role)| NodeProbeResult {
                    index: i,
                    role,
                    rtt_ms: Some(2),
                    patroni_state: Some("running".to_string()),
                    timeline: Some(1),
                })
                .collect()
        }

        async fn verify_writable_primary(&self, upstream_url: &str) -> anyhow::Result<bool> {
            let flags = self.writable_flags.lock().clone();
            if upstream_url.contains("node-1") {
                Ok(*flags.first().unwrap_or(&false))
            } else if upstream_url.contains("node-2") {
                Ok(*flags.get(1).unwrap_or(&false))
            } else {
                Ok(false)
            }
        }
    }

    fn test_ha_config(hold_timeout_ms: u64) -> HaConfig {
        HaConfig {
            mode: HaMode::Patroni,
            upstreams: vec![
                "postgresql://app:s3cr3t@node-1.internal:5432/appdb".to_string(),
                "postgresql://app:s3cr3t@node-2.internal:5432/appdb".to_string(),
            ],
            patroni_endpoints: vec![
                "http://node-1.internal:8008".to_string(),
                "http://node-2.internal:8008".to_string(),
            ],
            patroni_auth_header: "Bearer super-secret-token".to_string(),
            probe_interval_ms: 40,
            probe_timeout_ms: 200,
            failover_hold_timeout_ms: hold_timeout_ms,
            unhealthy_threshold: 2,
            ..Default::default()
        }
    }

    #[test]
    fn config_validation_and_redacted_debug() {
        let cfg = test_ha_config(5_000);
        assert!(cfg.validate("appdb").is_ok());

        let dbg = format!("{:?}", cfg);
        assert!(!dbg.contains("s3cr3t"), "password leaked in Debug: {}", dbg);
        assert!(
            !dbg.contains("super-secret-token"),
            "auth header leaked in Debug: {}",
            dbg
        );
        assert!(dbg.contains("[REDACTED]"));

        // Mismatched patroni_endpoints fails with PG-HA-0001
        let mut bad = cfg.clone();
        bad.patroni_endpoints.pop();
        let err = bad.validate("appdb").unwrap_err().to_string();
        assert!(err.contains("PG-HA-0001"), "expected PG-HA-0001, got: {}", err);

        // Single-endpoint sql_probe is valid (Aurora/RDS/Cloud SQL DNS-rebind mode)
        let single_sql = HaConfig {
            mode: HaMode::SqlProbe,
            upstreams: vec!["postgresql://app:pw@writer.cluster.internal:5432/appdb".to_string()],
            ..Default::default()
        };
        assert!(single_sql.validate("appdb").is_ok());
    }

    #[tokio::test]
    async fn state_machine_healthy_switching_healthy_and_degraded() {
        let prober = MockProber::new(
            vec![NodeRole::Primary, NodeRole::Replica { lag_bytes: Some(0) }],
            vec![true, false],
        );
        let coord = HaCoordinator::spawn("appdb", test_ha_config(250), prober.clone());

        // Wait for initial Healthy(0)
        let (active, gen1) = coord.wait_for_healthy_primary().await.expect("initial primary");
        assert_eq!(active.index, 0);
        assert_eq!(active.host_port, "node-1.internal:5432");

        // Trigger switchover gap: both nodes temporarily replicas/unreachable -> DegradedNoPrimary
        prober.set_roles(vec![
            NodeRole::Replica { lag_bytes: Some(0) },
            NodeRole::Unreachable {
                reason: "promoting".to_string(),
            },
        ]);
        prober.set_writable(vec![false, false]);
        coord.trigger_reactive_failover(FailoverReason::SqlState25006);
        assert_eq!(coord.current_state().as_str(), "switching");

        // Wait for timeout -> FailoverTimeout (57P03)
        let err = coord.wait_for_healthy_primary().await.unwrap_err();
        assert!(matches!(err, HaWaitError::FailoverTimeout { .. }));

        // Promote Node 2 -> recovers cleanly to Healthy(1)
        prober.set_roles(vec![
            NodeRole::Replica { lag_bytes: Some(128) },
            NodeRole::Primary,
        ]);
        prober.set_writable(vec![false, true]);
        let _ = coord.trigger_immediate_probe().await;

        let (active2, gen2) = coord
            .wait_for_healthy_primary()
            .await
            .expect("promoted node-2");
        assert_eq!(active2.index, 1);
        assert_eq!(active2.host_port, "node-2.internal:5432");
        assert!(gen2 > gen1);

        let prom = coord.render_prometheus_metrics();
        assert!(prom.contains("spectrapg_ha_state{database=\"appdb\"} 0"));
        assert!(prom.contains("spectrapg_ha_switchovers_total{database=\"appdb\",reason=\"sqlstate_25006\"} 1"));
        assert!(prom.contains("spectrapg_ha_replica_lag_bytes{database=\"appdb\",node=\"node-1.internal:5432\"} 128"));

        coord.shutdown();
    }

    #[tokio::test]
    async fn split_brain_guard_refuses_read_only_primary_candidate() {
        // Patroni reports node-1 as Primary, but PG writability check returns false (pg_is_in_recovery=true)
        let prober = MockProber::new(
            vec![NodeRole::Primary, NodeRole::Replica { lag_bytes: Some(0) }],
            vec![false, false],
        );
        let coord = HaCoordinator::spawn("splitdb", test_ha_config(180), prober.clone());

        let err = coord.wait_for_healthy_primary().await.unwrap_err();
        assert!(matches!(err, HaWaitError::FailoverTimeout { .. }));
        let snap = coord.topology_snapshot();
        assert!(
            snap.split_brain_rejections >= 1,
            "expected split-brain guard rejection count >= 1"
        );
        assert_ne!(snap.ha_state.as_str(), "healthy");
        coord.shutdown();
    }

    #[tokio::test]
    async fn multi_database_isolation_during_failover() {
        let prober_a = MockProber::new(
            vec![NodeRole::Primary, NodeRole::Replica { lag_bytes: Some(0) }],
            vec![true, false],
        );
        let prober_b = MockProber::new(
            vec![NodeRole::Primary, NodeRole::Replica { lag_bytes: Some(0) }],
            vec![true, false],
        );
        let coord_a = HaCoordinator::spawn("db_a", test_ha_config(5_000), prober_a.clone());
        let coord_b = HaCoordinator::spawn("db_b", test_ha_config(5_000), prober_b.clone());

        let _ = coord_a.wait_for_healthy_primary().await.unwrap();
        let _ = coord_b.wait_for_healthy_primary().await.unwrap();

        // Put DB A into Switching (no primary)
        prober_a.set_roles(vec![
            NodeRole::Unreachable {
                reason: "down".to_string(),
            },
            NodeRole::Unreachable {
                reason: "down".to_string(),
            },
        ]);
        prober_a.set_writable(vec![false, false]);
        coord_a.trigger_reactive_failover(FailoverReason::TcpError);

        // DB B must remain completely Healthy with 0 held transactions
        let db_b_ok = Arc::new(AtomicBool::new(false));
        let (active_b, _) = coord_b.wait_for_healthy_primary().await.unwrap();
        assert_eq!(active_b.index, 0);
        assert_eq!(coord_b.held_transactions(), 0);
        assert_eq!(coord_b.current_state().as_str(), "healthy");
        db_b_ok.store(true, Ordering::SeqCst);
        assert!(db_b_ok.load(Ordering::SeqCst));

        coord_a.shutdown();
        coord_b.shutdown();
    }
}
