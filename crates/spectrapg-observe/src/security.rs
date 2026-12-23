//! Lock-free security threat detection counters, bounded alert ring buffer,
//! and unified `SecurityDetectionReport` builder for SpectraPG.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{OnceLock, RwLock};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use spectrapg_diagnostics::{
    PG_SEC_0001, PG_SEC_0002, PG_SEC_0003, PG_SEC_0004, PG_SEC_0005, PG_SEC_0006, PG_SEC_0007,
};

const MAX_RECENT_ALERTS: usize = 200;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostureCheck {
    pub id: String,
    pub vector_id: String,
    pub status: String, // "pass" | "warn" | "fail"
    pub title: String,
    pub detail: String,
    pub remediation: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DetectorStatus {
    pub vector_id: String,
    pub name: String,
    pub diagnostic_code: String,
    pub status: String, // "ok" | "alert"
    pub total_events: u64,
    pub last_seen_ms: Option<u64>,
    pub mitigation_active: bool,
    pub summary: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SecurityAlert {
    pub id: String,
    pub vector_id: String,
    pub diagnostic_code: String,
    pub severity: String, // "critical" | "high" | "medium" | "low"
    pub code: String,
    pub message: String,
    pub timestamp_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SecurityDetectionReport {
    pub service: String,
    pub generated_at_ms: u64,
    pub active_kids: Vec<String>,
    pub revoked_kids: Vec<String>,
    pub posture_checks: Vec<PostureCheck>,
    pub detectors: Vec<DetectorStatus>,
    pub recent_alerts: Vec<SecurityAlert>,
}

#[derive(Default)]
struct CounterSlot {
    total: AtomicU64,
    last_seen_ms: AtomicU64,
}

impl CounterSlot {
    #[inline]
    fn record(&self, now_ms: u64) -> u64 {
        self.last_seen_ms.store(now_ms, Ordering::Relaxed);
        self.total.fetch_add(1, Ordering::Relaxed) + 1
    }

    #[inline]
    fn total(&self) -> u64 {
        self.total.load(Ordering::Relaxed)
    }

    #[inline]
    fn last_seen(&self) -> Option<u64> {
        let v = self.last_seen_ms.load(Ordering::Relaxed);
        if v == 0 { None } else { Some(v) }
    }
}

/// Global lock-free security detection registry for SpectraPG.
pub struct PgSecurityDetections {
    wire_auth_rejected: CounterSlot,
    wire_unknown_database: CounterSlot,
    rest_expired_jwt_rejected: CounterSlot,
    rest_denied_role_attempts: CounterSlot,
    rest_direct_bypass: CounterSlot,
    admin_auth_failures: CounterSlot,
    admin_quarantine_hits: CounterSlot,
    alerts: RwLock<VecDeque<SecurityAlert>>,
}

static GLOBAL_PG_DETECTIONS: OnceLock<PgSecurityDetections> = OnceLock::new();

impl PgSecurityDetections {
    pub fn new() -> Self {
        Self {
            wire_auth_rejected: CounterSlot::default(),
            wire_unknown_database: CounterSlot::default(),
            rest_expired_jwt_rejected: CounterSlot::default(),
            rest_denied_role_attempts: CounterSlot::default(),
            rest_direct_bypass: CounterSlot::default(),
            admin_auth_failures: CounterSlot::default(),
            admin_quarantine_hits: CounterSlot::default(),
            alerts: RwLock::new(VecDeque::with_capacity(MAX_RECENT_ALERTS)),
        }
    }

    pub fn global() -> &'static Self {
        GLOBAL_PG_DETECTIONS.get_or_init(Self::new)
    }

    #[inline]
    fn now_ms() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }

    fn push_alert(
        &self,
        vector_id: &str,
        diagnostic_code: &str,
        severity: &str,
        code: &str,
        message: impl Into<String>,
        metadata: Option<Value>,
        now_ms: u64,
    ) {
        if let Ok(mut guard) = self.alerts.try_write() {
            if guard.len() >= MAX_RECENT_ALERTS {
                guard.pop_front();
            }
            let seq = guard.len();
            guard.push_back(SecurityAlert {
                id: format!("pg-{}-{}", now_ms, seq),
                vector_id: vector_id.to_string(),
                diagnostic_code: diagnostic_code.to_string(),
                severity: severity.to_string(),
                code: code.to_string(),
                message: message.into(),
                timestamp_ms: now_ms,
                metadata,
            });
        }
    }

    pub fn record_wire_auth_rejected(&self, user: &str, db: &str) {
        let now = Self::now_ms();
        self.wire_auth_rejected.record(now);
        self.push_alert(
            "V1",
            PG_SEC_0001.code,
            "high",
            "PG_WIRE_USER_DENIED",
            format!("PGv3 wire startup rejected disallowed user '{}' for database '{}'", user, db),
            Some(serde_json::json!({ "user": user, "database": db })),
            now,
        );
    }

    pub fn record_wire_unknown_database(&self, db: &str) {
        let now = Self::now_ms();
        self.wire_unknown_database.record(now);
        self.push_alert(
            "V1",
            PG_SEC_0002.code,
            "medium",
            "PG_WIRE_UNKNOWN_DB",
            format!("PGv3 wire startup rejected unconfigured database '{}'", db),
            Some(serde_json::json!({ "database": db })),
            now,
        );
    }

    pub fn record_rest_expired_jwt(&self, reason: &str) {
        let now = Self::now_ms();
        self.rest_expired_jwt_rejected.record(now);
        self.push_alert(
            "V5",
            PG_SEC_0003.code,
            "high",
            "PG_REST_EXPIRED_JWT",
            format!("PostgREST rejected JWT: {}", reason),
            Some(serde_json::json!({ "reason": reason })),
            now,
        );
    }

    pub fn record_rest_denied_role(&self, role: &str) {
        let now = Self::now_ms();
        self.rest_denied_role_attempts.record(now);
        self.push_alert(
            "V5",
            PG_SEC_0004.code,
            "critical",
            "PG_REST_DENIED_SUPERUSER_ROLE",
            format!("Blocked PostgREST attempt to set privileged role '{}'", role),
            Some(serde_json::json!({ "role": role })),
            now,
        );
    }

    pub fn record_rest_direct_bypass(&self, path: &str) {
        let now = Self::now_ms();
        self.rest_direct_bypass.record(now);
        self.push_alert(
            "V5",
            PG_SEC_0005.code,
            "high",
            "PG_REST_DIRECT_BYPASS",
            format!(
                "Gateway-trusted PostgREST request on {} lacked x-spectra-request-id (possible direct bypass)",
                path
            ),
            Some(serde_json::json!({ "path": path })),
            now,
        );
    }

    pub fn record_admin_auth_failure(&self, path: &str) {
        let now = Self::now_ms();
        self.admin_auth_failures.record(now);
        self.push_alert(
            "V10",
            PG_SEC_0006.code,
            "high",
            "PG_ADMIN_AUTH_FAILURE",
            format!("Unauthorized SpectraPG Admin API request on {}", path),
            Some(serde_json::json!({ "path": path })),
            now,
        );
    }

    pub fn record_admin_quarantine_hit(&self, path: &str) {
        let now = Self::now_ms();
        self.admin_quarantine_hits.record(now);
        self.push_alert(
            "V10",
            PG_SEC_0007.code,
            "low",
            "PG_ADMIN_QUARANTINE_HIT",
            format!("Request hit quarantined SpectraPG embedded UI route {}", path),
            Some(serde_json::json!({ "path": path })),
            now,
        );
    }

    pub fn build_report(&self, posture_checks: Vec<PostureCheck>, admin_auth_required: bool) -> SecurityDetectionReport {
        let make = |vector_id: &str,
                    name: &str,
                    diagnostic_code: &str,
                    slot: &CounterSlot,
                    mitigation_active: bool,
                    summary: &str| {
            let total = slot.total();
            DetectorStatus {
                vector_id: vector_id.to_string(),
                name: name.to_string(),
                diagnostic_code: diagnostic_code.to_string(),
                status: if total > 0 { "alert".to_string() } else { "ok".to_string() },
                total_events: total,
                last_seen_ms: slot.last_seen(),
                mitigation_active,
                summary: summary.to_string(),
            }
        };

        let detectors = vec![
            make(
                "V1",
                "wire_auth_rejected",
                PG_SEC_0001.code,
                &self.wire_auth_rejected,
                true,
                "PGv3 wire connections rejected by allowed_users (FATAL 28000)",
            ),
            make(
                "V1",
                "wire_unknown_database",
                PG_SEC_0002.code,
                &self.wire_unknown_database,
                true,
                "PGv3 wire connections targeting unconfigured databases (FATAL 3D000)",
            ),
            make(
                "V5",
                "rest_expired_jwt_rejected",
                PG_SEC_0003.code,
                &self.rest_expired_jwt_rejected,
                true,
                "PostgREST requests with expired/not-yet-valid JWTs rejected",
            ),
            make(
                "V5",
                "rest_denied_role_attempts",
                PG_SEC_0004.code,
                &self.rest_denied_role_attempts,
                true,
                "PostgREST attempts to assume privileged superuser roles blocked",
            ),
            make(
                "V5",
                "rest_direct_bypass",
                PG_SEC_0005.code,
                &self.rest_direct_bypass,
                true,
                "Gateway-trusted PostgREST requests arriving without x-spectra-request-id",
            ),
            make(
                "V10",
                "admin_auth_failures",
                PG_SEC_0006.code,
                &self.admin_auth_failures,
                admin_auth_required,
                "Unauthorized SpectraPG Admin API requests (401)",
            ),
            make(
                "V10",
                "admin_quarantine_hits",
                PG_SEC_0007.code,
                &self.admin_quarantine_hits,
                true,
                "Requests hitting quarantined embedded Admin UI routes (404)",
            ),
        ];

        let recent_alerts = self
            .alerts
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .rev()
            .cloned()
            .collect();

        SecurityDetectionReport {
            service: "spectrapg".to_string(),
            generated_at_ms: Self::now_ms(),
            active_kids: Vec::new(),
            revoked_kids: Vec::new(),
            posture_checks,
            detectors,
            recent_alerts,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pg_security_detections() {
        let det = PgSecurityDetections::new();
        det.record_rest_expired_jwt("exp in past");
        det.record_rest_denied_role("postgres");
        let report = det.build_report(vec![], true);
        assert_eq!(report.service, "spectrapg");
        assert_eq!(report.recent_alerts.len(), 2);
        assert_eq!(report.recent_alerts[0].diagnostic_code, "PG-SEC-0004");
        assert_eq!(report.recent_alerts[1].diagnostic_code, "PG-SEC-0003");
    }
}
