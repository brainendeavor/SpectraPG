# Multi-Database Upstreams & Strict Isolation Strategy

`SpectraPG` supports serving **multiple PostgreSQL databases** from a single process (hosted on the same PostgreSQL server or across distinct upstream hosts) while enforcing **strict memory, cache, catalog, telemetry, and security separation** between databases.

---

## Core Design Principles

1. **Zero Shared Mutable State Between Databases**: Every configured database is instantiated in [`crates/spectrapg-server/src/main.rs`](../crates/spectrapg-server/src/main.rs) as a completely self-contained vertical slice:
   - Dedicated `TransactionPool` (physical connections, semaphore, prepared statement cache, active client map)
   - Dedicated `CatalogCache` (`ArcSwap<CatalogSnapshot>` + dedicated `LISTEN/NOTIFY` introspection connection)
   - Dedicated `ObservabilityEngine` (query ring buffer, error snapshots, N+1 burst trackers, causal correlation scalar sets)
   - Dedicated `RestConfig` (`jwt_secret`, `anon_role`, `db_schema`, `max_rows`, and per-DB `enable_rest`)
2. **Strict Exact-Match Routing (No Wildcards, No Fallbacks, No Implicit Defaults)**:
   - Wildcard database keys (`"*"`) and empty keys are rejected at configuration load time ([`SpectraPgConfig::validate_databases`](../crates/spectrapg-server/src/lib.rs)).
   - PGv3 wire connections (`:6432`) must exactly match a configured database name (or an `admin_databases` console name). Unconfigured databases are rejected at startup with PostgreSQL `FATAL 3D000` ([`PoolRouter::handle_client_stream`](../crates/spectrapg-pool/src/lib.rs)).
   - PostgREST HTTP requests (`:3000`) must explicitly identify the target database via `/db/<name>/...` or `X-Spectra-Database: <name>` ([`handle_rest_request_routed`](../crates/spectrapg-rest/src/lib.rs)). Unscoped requests return `400 Bad Request`; unknown or REST-disabled databases return `404 Not Found`.
   - Admin HTTP query-data endpoints (`:6433`) strictly require `?db=<name>` (or `"database"` in JSON payloads for `/api/v1/correlate/operations`), returning `400 Bad Request` if omitted and `404 Not Found` if unknown ([`handle_admin_request_routed`](../crates/spectrapg-server/src/lib.rs)).

---

## Isolation Boundaries & Source Code References

| Isolation Layer | Implementation Reference | Contamination Vector Eliminated |
|---|---|---|
| **Connection Pool & Session State** | `TransactionPool` (`idle_backends`, `semaphore`, `server_params_template`, `sync_session_vars`, `checkin_backend`) in [`crates/spectrapg-pool/src/lib.rs`](../crates/spectrapg-pool/src/lib.rs) | Physical PostgreSQL backend connections, session `SET` variables, and open transactions are strictly confined to a single database's pool. |
| **Prepared Statement Cache (`SPECTRA_P_*`)** | `TransactionPool::global_statements` in [`crates/spectrapg-pool/src/lib.rs`](../crates/spectrapg-pool/src/lib.rs) | Identical SQL templates across databases never share `ParameterDescription`, `RowDescription`, or `pg_class.oid` metadata. |
| **Catalog & OID Introspection** | `CatalogRegistry` & `CatalogCache::spawn_schema_reload_watcher_named` in [`crates/spectrapg-catalog/src/lib.rs`](../crates/spectrapg-catalog/src/lib.rs) | `pg_class.oid` values are only unique per database; isolated `CatalogCache` snapshots and dedicated `LISTEN/NOTIFY` watchers prevent schema or OID collisions. |
| **Observability Ring Buffers & Causal Correlation** | `ObserveRegistry` & `ObservabilityEngine` (`ObserveState`, `correlate_query`) in [`crates/spectrapg-observe/src/lib.rs`](../crates/spectrapg-observe/src/lib.rs) | Separate query ring buffers, error snapshots, N+1 burst trackers, and `external_operations` scalar sets ensure DB A's traffic cannot evict DB B's telemetry and DB A's returned `DataRow` values can never cross-contaminate DB B's causal trace correlation. |
| **Strict Wire Routing** | `PoolRouter::handle_client_stream` in [`crates/spectrapg-pool/src/lib.rs`](../crates/spectrapg-pool/src/lib.rs) | Clients cannot probe or connect to unconfigured databases (e.g. `postgres` or another tenant DB on the same host); rejected with `FATAL 3D000`. |
| **Per-DB User Allowlist** | `PoolConfig::allowed_users` & `TransactionPool::handle_startup_session` in [`crates/spectrapg-pool/src/lib.rs`](../crates/spectrapg-pool/src/lib.rs) | Optional `allowed_users` list per database rejects unauthorized PGv3 startup users with `FATAL 28000` (`invalid_authorization_specification`). |
| **Cryptographic `CancelRequest` Keys** | `generate_cancel_secret_key` & `PoolRouter::route_cancel_request` in [`crates/spectrapg-pool/src/lib.rs`](../crates/spectrapg-pool/src/lib.rs) | Uses `ring::rand::SystemRandom` for 32-bit `secret_key` generation so a client in DB A cannot guess or forge `(process_id, secret_key)` to cancel an active query in DB B. |
| **Wire Admin Console Scoping** | `PoolRouter::handle_admin_session` & `PoolRouter::execute_admin_command` in [`crates/spectrapg-pool/src/lib.rs`](../crates/spectrapg-pool/src/lib.rs) | Cross-database `SHOW POOLS`, `SHOW CLIENTS`, `SHOW DATABASES`, `PAUSE [db]`, and `RESUME [db]` are restricted exclusively to `admin_databases` (`spectrapg`/`pgbouncer`). |
| **PostgREST JWT & RLS Isolation** | `RestDatabaseTarget` & `handle_rest_request_routed` in [`crates/spectrapg-rest/src/lib.rs`](../crates/spectrapg-rest/src/lib.rs) | Per-database `jwt_secret`, `anon_role`, `db_schema`, `max_rows`, and `enable_rest`. Bearer JWTs with an invalid signature for the target database's `jwt_secret` are strictly rejected with `401 Unauthorized`. |
| **Admin HTTP Scoped Diagnostics** | `handle_admin_request_routed` in [`crates/spectrapg-server/src/lib.rs`](../crates/spectrapg-server/src/lib.rs) | Every query-data endpoint requires `?db=<name>`, guaranteeing diagnostics and schema introspection never mix data across databases. |

---

## Configuration Examples

### 1. `spectra-pg.toml`

```toml
[databases.app_primary]
url = "postgresql://primary_user:secret@db-host:5432/app_primary"
pool_size = 20
pool_mode = "transaction"
allowed_users = ["primary_user", "app_service"]
db_schema = "public"
jwt_secret = "primary-hmac-secret"
enable_rest = true

[databases.app_analytics]
url = "postgresql://analytics_user:secret@db-host:5432/app_analytics"
pool_size = 10
allowed_users = ["analytics_user"]
enable_rest = false
```

### 2. 12-Factor Environment Variables

```bash
export SPECTRA_PG__DATABASES__APP_PRIMARY__URL="postgresql://primary_user:secret@db-host:5432/app_primary"
export SPECTRA_PG__DATABASES__APP_PRIMARY__POOL_SIZE="20"
export SPECTRA_PG__DATABASES__APP_PRIMARY__ALLOWED_USERS="primary_user,app_service"
export SPECTRA_PG__DATABASES__APP_PRIMARY__JWT_SECRET="primary-hmac-secret"

export SPECTRA_PG__DATABASES__APP_ANALYTICS__URL="postgresql://analytics_user:secret@db-host:5432/app_analytics"
export SPECTRA_PG__DATABASES__APP_ANALYTICS__POOL_SIZE="10"
export SPECTRA_PG__DATABASES__APP_ANALYTICS__ENABLE_REST="false"
```

Or compact comma-separated form:

```bash
export SPECTRA_PG__DATABASES="app_primary=postgresql://.../app_primary,app_analytics=postgresql://.../app_analytics"
```

### 3. CLI Flags

```bash
spectrapg \
  -d app_primary=postgresql://primary_user:secret@db-host:5432/app_primary \
  -d app_analytics=postgresql://analytics_user:secret@db-host:5432/app_analytics
```

---

## Request Routing Quick Reference

- **PGv3 Wire (`:6432`)**: Standard connection string with exact database name, e.g. `postgresql://app_service@spectrapg:6432/app_primary`.
- **Admin Console (`:6432`)**: Connect to `spectrapg` or `pgbouncer` (`SHOW POOLS`, `SHOW DATABASES`, `SHOW STATS`, `SHOW CLIENTS`, `PAUSE app_primary`, `RESUME app_primary`).
- **PostgREST (`:3000`)**:
  - `GET /db/app_primary/orders?limit=10`
  - or `GET /orders?limit=10` with header `X-Spectra-Database: app_primary`
- **Admin HTTP (`:6433`)**:
  - `GET /healthz`, `GET /api/v1/pools`, `GET /metrics` (aggregate + `{database="..."}` labels)
  - `GET /api/v1/diagnostics?db=app_primary`
  - `GET /api/v1/catalog?db=app_primary`
  - `POST /api/v1/correlate/operations` with `{"database": "app_primary", ...}`
