# SpectraPG HA Upstream Router & Zero-Drop Switchover Specification

> **Target Repository:** [`brainendeavor/SpectraPG`](https://github.com/brainendeavor/SpectraPG)  
> **Status:** **Phase 1 Implemented (`v0.8.0`+)** — Core HA primary routing (`patroni`, `http_probe`, `sql_probe`), zero-drop switchover hold gate, double-verified split-brain guard, `PG-HA-0001..0006` diagnostics, Admin API, Prometheus metrics, `SHOW HA`, catalog watcher rebind, and chaos/Docker verification. Phase 2 (`<db>:ro` & PostgREST read-replica routing) remains optional/planned.  
> **Scope:** Standalone specification — zero external application dependencies, 100% aligned with `SpectraPG`'s standalone-first philosophy, strict multi-database isolation, `SPECTRA_<hash>` global prepared statement cache, and `SpectraConsole` discovery contract.

---

## 1. Motivation & Design Goal

Standard PostgreSQL High Availability with **Patroni + `etcd`** traditionally requires **two** proxy layers in front of PostgreSQL:
- **HAProxy** (polls Patroni `:8008/primary` to route TCP traffic to the current read-write leader), **and**
- **PgBouncer** (multiplexes application connections and pools transactions).

Because `SpectraPG` already replaces `PgBouncer` with a zero-copy Rust PGv3 transaction pooler, global prepared statement remapper, wire observability tap, and `PAUSE`/`RESUME` engine, adding a **Patroni-aware HA Upstream Coordinator** directly into `SpectraPG` eliminates HAProxy completely while unlocking a capability HAProxy alone cannot deliver:

**Zero-Drop Planned Switchovers:** During a 1–3 second `patronictl switchover` (or fast automatic failover), `SpectraPG` automatically holds new client transactions in its queue without tearing down client TCP sockets, drains stale primary backends, connects to the newly promoted primary, transparently re-prepares `SPECTRA_<hash>` statements on fresh connections, and resumes—**clients experience a brief latency bump instead of dropped connections or SQL errors.**

```
Applications (ORM / SQLx / Kysely / Prisma / psql)
        │  PGv3 Wire (:6432)  |  PostgREST (:3000)
        ▼
┌───────────────────────────────────────────────────────────────────────────┐
│ SpectraPG (Single Rust Binary)                                            │
│  ┌─────────────────────────────────────────────────────────────────────┐  │
│  │ New Crate: `spectrapg-ha` (Per-Database Isolated HA Coordinator)    │  │
│  │  • Polls Patroni :8008/primary & /replica (or native pg_is_in_rec)  │  │
│  │  • Reactive trigger on TCP reset / SQLSTATE 25006 / 57P01           │  │
│  │  • State Machine: Healthy -> Switching (auto-PAUSE) -> Healthy      │  │
│  └──────────────────────────────┬──────────────────────────────────────┘  │
│                                 ▼                                         │
│  ┌─────────────────────────────────────────────────────────────────────┐  │
│  │ `spectrapg-pool` (`TransactionPool` + `ArcSwap<ActiveUpstream>`)    │  │
│  │  • Holds queued tx up to `failover_hold_timeout_ms`                 │  │
│  │  • Evicts stale `BackendConn` instances bound to old primary        │  │
│  │  • Auto-re-prepares `SPECTRA_<hash>` on fresh new-primary backends  │  │
│  └──────────────────────────────┬──────────────────────────────────────┘  │
└─────────────────────────────────┼─────────────────────────────────────────┘
                                  │
           ┌──────────────────────┴──────────────────────┐
           ▼                                             ▼
  PostgreSQL Primary (:5432)                  PostgreSQL Standby (:5432)
  + Patroni Sidecar (:8008)                   + Patroni Sidecar (:8008)
```

---

## 2. Core Design Invariants (Non-Negotiable)

1. **Standalone-First & Backward Compatible:** Existing single-URL configs (`[upstream].url` or `[databases.<name>].url`) behave identically with zero HA overhead when `[databases.<name>.ha]` is omitted.
2. **Strict Multi-Database Isolation Preserved:** Each configured `[databases.<name>]` slice owns its own independent `HaCoordinator`, active upstream `ArcSwap`, health probes, metrics, and failover state. A failover in database `A` never affects database `B`.
3. **Never Route Writes to a Read-Only Standby (Double-Verified Safety):** Even if Patroni's HTTP endpoint returns `200`, `SpectraPG` verifies `SELECT pg_is_in_recovery()` returns `false` (and `current_setting('transaction_read_only')` is `off`) during initial backend handshake before marking a promoted upstream writable. Writes are always routed exclusively to the single verified Primary, leveraging PostgreSQL's native WAL streaming replication (never dual-written).
4. **Zero-Copy Hot Path Preserved:** Topology probing runs on an asynchronous background task completely off the PGv3 wire hot path. Hot-path checkout performs a single lock-free `ArcSwap::load()` to read the active primary endpoint.
5. **100% `SPECTRA_<hash>` Cache Transparency:** Because `BackendConn` already tracks per-connection `prepared_statements: HashSet<String>` (`crates/spectrapg-pool/src/lib.rs`), destroying old-primary `BackendConn` instances and opening new ones against the new primary naturally causes `TransactionPool` to re-send `Parse` (`SPECTRA_<hash>`) transparently on first use while preserving `TransactionPool::global_statements` metadata (`param_desc_raw`, `row_desc_raw`).
6. **Private-Network Probe Transport:** `HttpRoleProber` (`http://`) and `SqlRoleProber` (`NoTls`) are designed for private VPC, WireGuard, Kubernetes pod, or loopback sidecar networks with optional `patroni_auth_header` / `http_auth_header` authentication, keeping the binary lean with zero heavy HTTP/TLS client crates.

---

## 3. Configuration Schema (`spectra-pg.toml` & 12-Factor Env Vars)

Extend `[upstream]` (single-DB mode) and `[databases.<name>]` (multi-DB mode) with an optional `ha` section:

```toml
[databases.app_primary]
pool_size = 30
pool_mode = "transaction"
allowed_users = ["app_service"]
db_schema = "public"

[databases.app_primary.ha]
# Discovery mode: "disabled" (default) | "patroni" | "http_probe" | "sql_probe"
mode = "patroni"

# Candidate PostgreSQL endpoints (order = initial tie-break preference)
upstreams = [
  "postgresql://app_service:secret@db-1.internal:5432/app_primary",
  "postgresql://app_service:secret@db-2.internal:5432/app_primary",
]

# HTTP role-probe base URLs matching `upstreams` 1:1 (required for "patroni" & "http_probe";
# also accepts alias `http_endpoints`)
patroni_endpoints = [
  "http://db-1.internal:8008",
  "http://db-2.internal:8008",
]

# Optional Authorization header for secured Patroni/HTTP probe APIs (also accepts `http_auth_header`)
patroni_auth_header = ""

# Optional custom paths for mode = "http_probe" (defaults match Patroni)
http_primary_path = "/primary"
http_replica_path = "/replica"
# http_replica_lag_query_param = "lag" # defaults to "lag" for mode = "patroni"

# Background topology poll interval (ms)
probe_interval_ms = 500
# Per-probe HTTP / TCP timeout (ms)
probe_timeout_ms = 1000

# Max time (ms) to hold queued incoming transactions while switching to a new Primary.
# Planned Patroni switchovers typically complete in 1,000–3,000 ms.
failover_hold_timeout_ms = 10000

# Minimum consecutive probe failures before triggering reactive failover (or immediate on TCP/25006)
unhealthy_threshold = 2

# Optional Phase 2: Route explicit read-only pool / PostgREST GETs to healthy standbys
read_replica_routing = false
# Maximum replication lag (bytes) tolerated for a replica to receive read traffic (Patroni ?lag=...)
max_replica_lag_bytes = 1048576 # 1 MiB
```

**Validation Rules (Startup Fail-Fast):**
- If `ha.mode == "patroni"` or `"http_probe"`, `patroni_endpoints`/`http_endpoints.len()` must equal `upstreams.len()` and be `>= 2`; otherwise fail startup with `PG-HA-0001`.
- If `ha.mode == "sql_probe"`, `upstreams.len() >= 1`: `>= 2` enables multi-node discovery (CloudNativePG, `repmgr`, `pg_auto_failover`, Stolon, streaming replication), while `== 1` enables single-endpoint DNS-rebind failover (AWS Aurora/RDS Multi-AZ, Google Cloud SQL/AlloyDB, Azure Flexible Server, K8s `-rw` Services) using native PostgreSQL `SELECT pg_is_in_recovery()` probes.
- When `ha.mode != "disabled"`, `[databases.<name>].url` may be omitted (the initial template is derived from `ha.upstreams[0]`).
- Never allow wildcard database names; all existing `SpectraPgConfig::validate_databases` rules apply.

**12-Factor Environment Variables:**
All HA settings can be supplied via `SPECTRA_PG__UPSTREAM__HA__<FIELD>` (single-DB mode) or `SPECTRA_PG__DATABASES__<NAME>__HA__<FIELD>` (multi-DB mode):
`MODE`, `UPSTREAMS` (CSV), `PATRONI_ENDPOINTS` / `HTTP_ENDPOINTS` (CSV), `PATRONI_AUTH_HEADER` / `HTTP_AUTH_HEADER`, `HTTP_PRIMARY_PATH`, `HTTP_REPLICA_PATH`, `HTTP_REPLICA_LAG_QUERY_PARAM`, `PROBE_INTERVAL_MS`, `PROBE_TIMEOUT_MS`, `FAILOVER_HOLD_TIMEOUT_MS`, `UNHEALTHY_THRESHOLD`, `READ_REPLICA_ROUTING`, and `MAX_REPLICA_LAG_BYTES`.

### Platform Configuration Recipes

#### CloudNativePG / `repmgr` / `pg_auto_failover` / Streaming Replication (`sql_probe`, multi-node)
```toml
[databases.app_primary.ha]
mode = "sql_probe"
upstreams = [
  "postgresql://app:secret@pg-cluster-1.internal:5432/app_primary",
  "postgresql://app:secret@pg-cluster-2.internal:5432/app_primary",
]
probe_interval_ms = 500
failover_hold_timeout_ms = 10000
```

#### Managed Cloud PostgreSQL — Aurora / RDS Multi-AZ / Cloud SQL / AlloyDB (`sql_probe`, single-endpoint DNS-rebind)
```toml
[databases.app_primary.ha]
mode = "sql_probe"
upstreams = ["postgresql://app:secret@writer.cluster.internal:5432/app_primary"]
probe_interval_ms = 1000
failover_hold_timeout_ms = 15000
```

#### Custom HTTP `200`/`503` Sidecar (`http_probe`)
```toml
[databases.app_primary.ha]
mode = "http_probe"
upstreams = [
  "postgresql://app:secret@db-1.internal:5432/app_primary",
  "postgresql://app:secret@db-2.internal:5432/app_primary",
]
http_endpoints = [
  "http://db-1.internal:8080",
  "http://db-2.internal:8080",
]
http_primary_path = "/health/primary"
http_replica_path = "/health/replica"
```

---

## 4. Workspace & Crate Architecture

### 4.1 New Crate: `crates/spectrapg-ha`

| Component | Responsibility |
| :--- | :--- |
| `HaConfig` & `HaMode` | Config validation, redacted `Debug` impl (never prints passwords or `patroni_auth_header`). |
| `NodeRole` & `NodeHealth` | Per-upstream snapshot: `Primary`, `Replica { lag_bytes: Option<u64> }`, `Unreachable { reason }`, `last_checked_at`, `rtt_ms`, `patroni_state`, `timeline`. |
| `HaState` | Cluster state machine: `Healthy { primary_idx }`, `Switching { started_at, previous_primary_idx }`, `DegradedNoPrimary { since }`. |
| `TopologyProber` (Trait) | Two built-in implementations:<br>1. `HttpRoleProber` (with `patroni` preset): concurrent HTTP `GET <primary_path>` (200 = Primary) & `GET <replica_path>[?<lag_param>=<bytes>]` (200 = eligible Replica) using existing `hyper` client (zero heavy new deps!), with permissive `lag` JSON deserialization (`integer` / numeric string / `"unknown"` / `null`).<br>2. `SqlRoleProber`: lightweight PGv3 SQL probe running `SELECT pg_is_in_recovery(), current_setting('transaction_read_only'), COALESCE(pg_wal_lsn_diff(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn()), 0)`. |
| `HaCoordinator` | Background `tokio` task managing `ArcSwap<TopologySnapshot>`, `tokio::sync::Notify` for instant reactive re-probing, `watch::Sender<HaState>` for pool notification, and Prometheus counters. |

### 4.2 Integration into `crates/spectrapg-pool`

1. **Dynamic Upstream Target in `TransactionPool`:**
   - Replace static `config.upstream_addr` lookup in `BackendConn::connect()` with `active_primary: Arc<ArcSwap<PoolConfig>>` (in single-upstream mode, wraps the static `PoolConfig` with zero behavior change).
   - Tag every `BackendConn` with `upstream_generation: u64` (incremented monotonically on every leader swap).
2. **Zero-Drop Switchover State Machine (`TransactionPool::checkout_backend`):**
   - When `HaCoordinator` transitions `Healthy -> Switching`:
     1. Immediately flushes and closes all **idle** `BackendConn` instances whose `upstream_generation < current_generation`.
     2. Incoming `checkout_backend()` calls wait on a `tokio::sync::watch` / `Notify` gate (bounded by `failover_hold_timeout_ms`) — **client TCP connections remain open and idle transactions wait seamlessly**.
     3. Any **in-flight** transaction caught mid-switchover on the old primary receives the authentic PostgreSQL error (never silently retried mid-transaction, preserving ACID semantics!), and its stale `BackendConn` is immediately discarded on checkin rather than returned to `idle_backends`.
   - When `HaCoordinator` verifies the new Primary (`GET /primary == 200` **AND** first `BackendConn` passes `pg_is_in_recovery() == false`):
     1. Updates `active_primary` via `ArcSwap::store(...)` and increments `upstream_generation`.
     2. Pre-warms `min_idle` physical backend connections to the new Primary.
     3. Transitions `Switching -> Healthy` and wakes all held client checkouts.
   - If `failover_hold_timeout_ms` expires with no healthy Primary (`DegradedNoPrimary`):
     - Held checkouts fail cleanly with standard PostgreSQL `ErrorResponse ('E')` SQLSTATE `57P03` (`cannot_connect_now`: `"SpectraPG HA: no writable primary available within failover timeout"`) and log diagnostic `PG-HA-0003`.
3. **Reactive Fast-Path Failover Trigger:**
   - Do not wait for the 500ms background poll timer if a real client query hits:
     - Upstream TCP connection refused / reset / EOF during idle checkout
     - PostgreSQL `ErrorResponse` with SQLSTATE `25006` (`read_only_sql_transaction` — primary just demoted!) or `57P01` (`admin_shutdown` — primary shutting down for switchover!)
   - Immediately call `ha_coordinator.trigger_immediate_probe()` and transition pool into `Switching` state so failover completes in minimal milliseconds!
4. **Catalog Watcher Rebind (`spectrapg-catalog`):**
   - Subscribe `CatalogCache`'s `LISTEN/NOTIFY` schema-reload watcher to `HaCoordinator`'s generation changes so PostgREST catalog introspection reconnects automatically to the new Primary after switchover.

### 4.3 Optional Phase 2 Extension: Read-Replica Routing
- Keep disabled by default (`read_replica_routing = false`) to avoid accidental stale-read surprises for applications expecting immediate read-after-write consistency.
- When enabled:
  - Expose an explicit read-only virtual database alias `<db_name>:ro` (or route `SpectraPG` PostgREST `GET`/`HEAD` requests when `Prefer: tx=read-only` or configured) to a separate `replica_pool` backed by healthy standbys within `max_replica_lag_bytes`, automatically falling back to Primary if no replica is healthy/within lag.

---

## 5. Observability, Admin API, Wire Console & `SpectraConsole` Integration

### 5.1 New Diagnostic Codes (`diagnostics/catalog.toml`)
Following `schema = "spectra.diagnostic-catalog/v1"`:

| Code | Severity | Stage | Meaning & Remediation |
| :--- | :---: | :--- | :--- |
| `PG-HA-0001` | `critical` | Startup | Invalid HA configuration (e.g. mismatched `patroni_endpoints` length or `< 2` upstreams). |
| `PG-HA-0002` | `info` / `warning` | Runtime | Primary switchover initiated (`old_primary -> new_primary`, trigger reason: `patroni_change` \| `sqlstate_25006` \| `tcp_error`). |
| `PG-HA-0003` | `error` | Runtime | Failover hold timeout exceeded (`DegradedNoPrimary`); check Patroni / `etcd` quorum. |
| `PG-HA-0004` | `warning` | Runtime | Split-brain guard triggered: candidate reported Primary by HTTP probe but `pg_is_in_recovery()` returned `true` (write routing refused!). |
| `PG-HA-0005` | `warning` | Runtime | All replicas unreachable or exceeding `max_replica_lag_bytes`; read traffic fell back to Primary. |
| `PG-HA-0006` | `info` | Runtime | Switchover completed cleanly (`duration_ms`, `held_transactions_resumed`, `new_primary`). |

### 5.2 Admin HTTP API (`:6433`) & `SpectraConsole` Discovery
- **`GET /api/v1/status` (unauthenticated discovery):** Emits `"ha_enabled": true/false` and includes `"ha"` in `"capabilities"` when enabled (alongside `spectra.service-status/v1` `"node_kind": "storage_gateway"` and `"observability_role": "trace_correlator"`) so `SpectraConsole` automatically lights up an **HA Topology** panel for HA-configured `SpectraPG` instances.
- **`GET /api/v1/ha?db=<name>` (authenticated):** Returns current `HaState`, active primary, per-node role/RTT/lag/timeline, `upstream_generation`, `switchover_count`, `last_switchover_ms`, and `held_transactions`.
- **`POST /api/v1/ha/reprobe?db=<name>` (authenticated):** Forces an immediate topology probe.
- **Prometheus `/metrics`:**
  - `spectrapg_ha_state{database="..."}` (`0=healthy`, `1=switching`, `2=degraded`)
  - `spectrapg_ha_switchovers_total{database="...",reason="..."}`
  - `spectrapg_ha_switchover_duration_seconds{database="..."}`
  - `spectrapg_ha_held_transactions{database="..."}`
  - `spectrapg_ha_node_up{database="...",node="...",role="..."}`
  - `spectrapg_ha_replica_lag_bytes{database="...",node="..."}`

### 5.3 PgBouncer Wire Admin Console (`:6432` -> `spectrapg` / `pgbouncer`)
- Extend `SHOW DATABASES` with `ha_state` and `active_upstream` columns.
- Add `SHOW HA` returning one row per database/node (`database`, `node`, `role`, `state`, `lag_bytes`, `rtt_ms`, `generation`).

---

## 6. Verification & Chaos Test Suite (Implemented)

1. **Unit Tests (`crates/spectrapg-ha` — 5 tests):**
   - Config validation (`PG-HA-0001`), single-endpoint `sql_probe`, and redacted `Debug` output.
   - Permissive `PatroniBody.lag` deserialization (`integer`, `"unknown"`, numeric string, `null`, omitted).
   - State machine transitions (`Healthy -> Switching -> DegradedNoPrimary -> Healthy`) and Prometheus metrics rendering.
   - Split-brain guard test (`PG-HA-0004`): mock Patroni returns HTTP `200` on `/primary`, mock PG handshake returns `pg_is_in_recovery() = true` → asserts `SpectraPG` refuses to route writes.
   - Multi-database isolation test: failover on DB `A` leaves DB `B` healthy with `0` held transactions.
2. **In-Process Switchover Chaos Test (`crates/spectrapg-pool/tests/ha_switchover_chaos.rs`):**
   - Spawns two in-process mock PGv3 servers (Node 1 & Node 2) with per-connection `SPECTRA_*` tracking (`26000` enforcement) and `pg_is_in_recovery()` verification.
   - Drives 32 concurrent Extended Query clients through a switchover promotion gap and verifies **0 client errors**, transparent `SPECTRA_<hash>` auto-re-prepare on Node 2, `0` lingering Node 1 connections, `SHOW DATABASES`/`SHOW HA` output, and clean SQLSTATE `57P03` on failover timeout.
3. **End-to-End Live Docker Switchover Drill (`scripts/e2e_ha_patroni.sh`):**
   - Docker Compose with `etcd` + 2× Patroni PostgreSQL 16 (`spilo-16`) behind `SpectraPG`.
   - Verifies `/api/v1/status`, `/api/v1/ha`, `/metrics`, `SHOW HA`, zero-error planned `patronictl switchover --force` under continuous writes, and `CatalogCache` `LISTEN/NOTIFY` continuity on the promoted primary.
