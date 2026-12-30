# SpectraPG HA Upstream Router & Zero-Drop Switchover Specification

> **Target Repository:** [`brainendeavor/SpectraPG`](https://github.com/brainendeavor/SpectraPG)  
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
3. **Never Route Writes to a Read-Only Standby (Double-Verified Safety):** Even if Patroni's HTTP endpoint returns `200`, `SpectraPG` verifies `SELECT pg_is_in_recovery()` returns `false` (and `SHOW transaction_read_only` is `off`) during initial backend handshake before marking a promoted upstream writable.
4. **Zero-Copy Hot Path Preserved:** Topology probing runs on an asynchronous background task completely off the PGv3 wire hot path. Hot-path checkout performs a single lock-free `ArcSwap::load()` to read the active primary endpoint.
5. **100% `SPECTRA_<hash>` Cache Transparency:** Because `BackendConn` already tracks per-connection `prepared_statements: HashSet<String>` (`crates/spectrapg-pool/src/lib.rs`), destroying old-primary `BackendConn` instances and opening new ones against the new primary naturally causes `TransactionPool` to re-send `Parse` (`SPECTRA_<hash>`) transparently on first use while preserving `TransactionPool::global_statements` metadata (`param_desc_raw`, `row_desc_raw`).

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
- Never allow wildcard database names; all existing `SpectraPgConfig::validate_databases` rules apply.

---

## 4. Workspace & Crate Architecture

### 4.1 New Crate: `crates/spectrapg-ha`

| Component | Responsibility |
| :--- | :--- |
| `HaConfig` & `HaMode` | Config validation, redacted `Debug` impl (never prints passwords or `patroni_auth_header`). |
| `NodeRole` & `NodeHealth` | Per-upstream snapshot: `Primary`, `Replica { lag_bytes: Option<u64> }`, `Unreachable { reason }`, `last_checked_at`, `rtt_ms`, `patroni_state`, `timeline`. |
| `HaState` | Cluster state machine: `Healthy { primary_idx }`, `Switching { started_at, previous_primary_idx }`, `DegradedNoPrimary { since }`. |
| `TopologyProber` (Trait) | Two built-in implementations:<br>1. `HttpRoleProber` (with `patroni` preset): concurrent HTTP `GET <primary_path>` (200 = Primary) & `GET <replica_path>[?<lag_param>=<bytes>]` (200 = eligible Replica) using existing `hyper` client (zero heavy new deps!).<br>2. `SqlRoleProber`: lightweight PGv3 SQL probe running `SELECT pg_is_in_recovery(), current_setting('transaction_read_only'), COALESCE(pg_wal_lsn_diff(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn()), 0)`. |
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
- **`GET /api/v1/status` (unauthenticated discovery):** Add optional `"ha_enabled": true/false` summary field (and `spectra.service-status/v1` `"node_kind": "storage_gateway"`, `"observability_role": "trace_correlator"`) so `SpectraConsole` automatically lights up an **HA Topology** panel for HA-configured `SpectraPG` instances.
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

## 6. Verification & Chaos Testing Plan

1. **Unit Tests (`crates/spectrapg-ha`):**
   - State machine transitions (`Healthy -> Switching -> Healthy`, `Healthy -> Switching -> DegradedNoPrimary -> Healthy`).
   - Split-brain guard test (`PG-HA-0004`): mock Patroni returns HTTP `200` on `/primary`, mock PG handshake returns `pg_is_in_recovery() = true` → assert `SpectraPG` refuses to route writes.
   - Multi-database isolation test: trigger failover on DB `A` and verify DB `B` checkout latency is unaffected (`0` held transactions in DB `B`).
2. **In-Process Switchover Chaos Test (`crates/spectrapg-pool/tests/`):**
   - Spawn two mock PGv3 servers + mock Patroni HTTP health server.
   - Run 32 concurrent client tasks executing extended-protocol prepared statements (`SPECTRA_<hash>`) continuously.
   - Flip mock Patroni primary from Node 1 → Node 2 with a 1.5s promotion gap (Node 1 returns `57P01` or `25006`).
   - Assert:
     - All queued transactions during the 1.5s window complete cleanly on Node 2 (**0 client errors** on transactions started after switchover gate engages).
     - `SPECTRA_<hash>` prepared statements auto-re-prepare on Node 2 with zero `26000 invalid_sql_statement_name` errors.
     - Old Node 1 connections drop to `0`.
3. **End-to-End Live Docker Switchover Drill (`scripts/e2e_ha_patroni.sh`):**
   - Docker Compose with 2× PostgreSQL 16 + Patroni + `etcd` behind `SpectraPG`.
   - Drive real `sqlx` / `pg` read+write workload while running `patronictl switchover --force` AND `docker kill` (crash failover).
   - Verify 0 errors on planned switchover, sub-10s recovery on `SIGKILL` crash, and `CatalogCache` `LISTEN/NOTIFY` continuity.
