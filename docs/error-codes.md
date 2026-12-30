<!-- GENERATED FROM ../../diagnostics/catalog.toml — DO NOT EDIT BY HAND -->
# SpectraPG Diagnostic & Error Code Reference

Canonical diagnostic catalog (`spectra.diagnostic-catalog/v1`) for **SpectraPG** (`PG-*`). Every code has an immutable permalink under `https://fullspectra.io/~/err/<CODE>`.

## Quick-Reference Index

| Code | Domain | Kind | Severity | Stage | Title |
| :--- | :--- | :--- | :--- | :--- | :--- |
| [`PG-CFG-0001`](#pg-cfg-0001) | `cfg` | `error` | `error` | HTTP 401 (Admin API) | Admin API Token Required or Invalid |
| [`PG-CFG-0002`](#pg-cfg-0002) | `cfg` | `error` | `critical` | Startup (Pool Init) | Invalid or Missing Upstream Database URL |
| [`PG-CFG-0003`](#pg-cfg-0003) | `cfg` | `error` | `critical` | Startup (Validation) | Invalid Multi-Database Identifier |
| [`PG-CFG-0004`](#pg-cfg-0004) | `cfg` | `error` | `error` | HTTP 400 (Multi-DB API) | Missing Explicit Database Selector |
| [`PG-CFG-0005`](#pg-cfg-0005) | `cfg` | `error` | `critical` | Startup (Config Parse) | Invalid TOML Configuration |
| [`PG-CFG-0006`](#pg-cfg-0006) | `cfg` | `error` | `error` | Startup / REST Auth | PostgREST JWT Secret Configuration Error |
| [`PG-CFG-0007`](#pg-cfg-0007) | `cfg` | `error` | `error` | HTTP 403 (SQL Runner) | SQL Runner Write Queries Disabled |
| [`PG-AUTH-0001`](#pg-auth-0001) | `auth` | `error` | `error` | PGv3 Wire (SQLSTATE 28000) | PostgreSQL Wire Role Not Permitted |
| [`PG-REQ-0001`](#pg-req-0001) | `req` | `error` | `error` | HTTP 400 (PostgREST Compile) | PostgREST Query Compilation or Schema Validation Error |
| [`PG-REQ-0002`](#pg-req-0002) | `req` | `error` | `error` | PGv3 Wire (SQLSTATE 08P01) | PostgreSQL v3.0 Wire Protocol Framing Error |
| [`PG-REQ-0003`](#pg-req-0003) | `req` | `error` | `error` | PGv3 3D000 / HTTP 404 (Multi-DB) | Unconfigured PostgreSQL Database Slice |
| [`PG-RUN-0001`](#pg-run-0001) | `run` | `error` | `critical` | HTTP 503 / SQLSTATE 53300 (Pool) | PostgreSQL Connection Pool Exhausted or Upstream Unreachable |
| [`PG-RUN-0002`](#pg-run-0002) | `run` | `error` | `warning` | HTTP 409 (SQLSTATE 23*) | PostgreSQL Integrity Constraint Violation |
| [`PG-RUN-0003`](#pg-run-0003) | `run` | `error` | `error` | HTTP 403 (SQLSTATE 42501) | PostgreSQL Permission or Row-Level Security Denied |
| [`PG-RUN-0004`](#pg-run-0004) | `run` | `error` | `error` | HTTP 404 (SQLSTATE 42P01/42703/42883) | PostgreSQL Undefined Table, Column, or Function |
| [`PG-RUN-0005`](#pg-run-0005) | `run` | `error` | `error` | HTTP 500/504 (Upstream SQL Error) | PostgreSQL Query Execution Error or Statement Timeout |
| [`PG-SEC-0001`](#pg-sec-0001) | `sec` | `alert` | `error` | PGv3 Wire Security Detection (V1) | PGv3 Wire Disallowed User Rejected |
| [`PG-SEC-0002`](#pg-sec-0002) | `sec` | `alert` | `warning` | PGv3 Wire Security Detection (V1) | PGv3 Wire Unconfigured Database Rejected |
| [`PG-SEC-0003`](#pg-sec-0003) | `sec` | `alert` | `error` | PostgREST Security Detection (V5) | PostgREST Expired or Not-Yet-Valid JWT Rejected |
| [`PG-SEC-0004`](#pg-sec-0004) | `sec` | `alert` | `critical` | PostgREST Security Detection (V5) | PostgREST Privileged Superuser Role Blocked |
| [`PG-SEC-0005`](#pg-sec-0005) | `sec` | `alert` | `error` | PostgREST Security Detection (V5) | PostgREST Gateway-Trusted Direct Bypass Suspected |
| [`PG-SEC-0006`](#pg-sec-0006) | `sec` | `alert` | `error` | Control-Plane Security Detection (V10) | Unauthorized SpectraPG Admin API Request |
| [`PG-SEC-0007`](#pg-sec-0007) | `sec` | `alert` | `info` | Control-Plane Security Detection (V10) | Quarantined SpectraPG Embedded UI Hit |
| [`PG-HA-0001`](#pg-ha-0001) | `ha` | `error` | `critical` | Startup (HA Validation) | Invalid HA Upstream Configuration |
| [`PG-HA-0002`](#pg-ha-0002) | `ha` | `alert` | `info` | Runtime (HA Switchover) | Primary Switchover Initiated |
| [`PG-HA-0003`](#pg-ha-0003) | `ha` | `error` | `error` | Runtime (HA Failover Timeout) | HA Failover Hold Timeout Exceeded |
| [`PG-ALT-0001`](#pg-alt-0001) | `alt` | `alert` | `warning` | Observability Alert (N+1 Burst) | N+1 Query Burst Detected |
| [`PG-HA-0004`](#pg-ha-0004) | `ha` | `warning` | `warning` | Runtime (HA Split-Brain Guard) | HA Split-Brain Guard Refused Read-Only Candidate |
| [`PG-ALT-0002`](#pg-alt-0002) | `alt` | `alert` | `warning` | Observability Alert (Idle in Tx) | Idle-in-Transaction Bottleneck Detected |
| [`PG-HA-0005`](#pg-ha-0005) | `ha` | `warning` | `warning` | Runtime (HA Replica Fallback) | No Eligible Read Replica Available; Fell Back to Primary |
| [`PG-ALT-0003`](#pg-alt-0003) | `alt` | `alert` | `warning` | Observability Alert (Payload Bloat) | Column Wire Payload Bloat Detected |
| [`PG-HA-0006`](#pg-ha-0006) | `ha` | `alert` | `info` | Runtime (HA Switchover) | Primary Switchover Completed Cleanly |
| [`PG-ALT-0004`](#pg-alt-0004) | `alt` | `alert` | `warning` | Observability Alert (Slow Query) | Slow SELECT Query — Shadow EXPLAIN Candidate |
| [`PG-ALT-0005`](#pg-alt-0005) | `alt` | `alert` | `critical` | Observability Alert (Pool Saturation) | Connection Pool Saturation — Clients Waiting |
| [`PG-ALT-0006`](#pg-alt-0006) | `alt` | `alert` | `warning` | Observability Alert (Catalog Watcher) | Catalog LISTEN/NOTIFY Watcher Disconnected |

---

<a id="pg-cfg-0001"></a>

### `PG-CFG-0001` — Admin API Token Required or Invalid

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 401` | **Stage:** HTTP 401 (Admin API)
- **Permalink:** https://fullspectra.io/~/err/PG-CFG-0001

**Nature:** SpectraPG rejected a request to :6433 /api/v1/* with HTTP 401 Unauthorized because SPECTRA_PG_ADMIN_TOKEN is active and the caller's Bearer token was missing or mismatched.

**Common Causes:**
- SPECTRA_PG_ADMIN_TOKEN is set on SpectraPG, but missing on SpectraConsole (SC-CFG-0001).
- Token mismatch between SpectraPG and SpectraConsole (SC-CFG-0002).

**Remediation:**
- Set SPECTRA_PG_ADMIN_TOKEN to the exact same value on both SpectraPG and SpectraConsole, then restart SpectraConsole.

**Verification:** Open SpectraPG -> Pools & Cache in SpectraConsole and confirm pool metrics load.

**Related:** [`SC-CFG-0001`](https://fullspectra.io/~/err/SC-CFG-0001), [`SC-CFG-0002`](https://fullspectra.io/~/err/SC-CFG-0002)

---

<a id="pg-cfg-0002"></a>

### `PG-CFG-0002` — Invalid or Missing Upstream Database URL

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `critical` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** Startup (Pool Init)
- **Permalink:** https://fullspectra.io/~/err/PG-CFG-0002

**Nature:** SpectraPG could not parse or connect to the upstream PostgreSQL URL.

**Common Causes:**
- Missing DATABASE_URL / --upstream / [databases.<name>].upstream_url.
- Unescaped special characters (e.g. @, :, #) in the database password.

**Remediation:**
- Provide a valid postgres://user:pass@host:5432/dbname URL with URL-encoded password characters.

**Verification:** Check SpectraPG -> Pools & Cache for active/idle backend connections.

---

<a id="pg-cfg-0003"></a>

### `PG-CFG-0003` — Invalid Multi-Database Identifier

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `critical` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** Startup (Validation)
- **Permalink:** https://fullspectra.io/~/err/PG-CFG-0003

**Nature:** A configured database slice name in spectra-pg.toml is empty or uses the forbidden wildcard '*'.

**Common Causes:**
- Attempting to configure a catch-all wildcard database pool.

**Remediation:**
- Declare every PostgreSQL database explicitly under [databases.<name>].

**Verification:** Restart SpectraPG and confirm all expected database names appear in /api/v1/status.

**Related:** [`PG-CFG-0004`](https://fullspectra.io/~/err/PG-CFG-0004)

---

<a id="pg-cfg-0004"></a>

### `PG-CFG-0004` — Missing Explicit Database Selector

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 400` | **Stage:** HTTP 400 (Multi-DB API)
- **Permalink:** https://fullspectra.io/~/err/PG-CFG-0004

**Nature:** A multi-database SpectraPG instance received an Admin or PostgREST request without specifying which database slice to target.

**Common Causes:**
- Calling /api/v1/queries without ?db=<name> or PostgREST without /db/<name>/... or X-Spectra-Database.

**Remediation:**
- Pass ?db=<name> on Admin API calls (SpectraConsole attaches this automatically via the DB dropdown).

**Verification:** Re-issue the request with ?db=<name> and verify HTTP 200.

**Related:** [`PG-CFG-0003`](https://fullspectra.io/~/err/PG-CFG-0003)

---

<a id="pg-cfg-0005"></a>

### `PG-CFG-0005` — Invalid TOML Configuration

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `critical` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** Startup (Config Parse)
- **Permalink:** https://fullspectra.io/~/err/PG-CFG-0005

**Nature:** spectra-pg.toml failed TOML syntax or schema parsing.

**Common Causes:**
- Invalid bind address, pool size, or malformed [databases.*] section.

**Remediation:**
- Validate spectra-pg.toml against the reference schema and fix the reported field.

**Verification:** Restart SpectraPG and verify /healthz returns HTTP 200.

---

<a id="pg-cfg-0006"></a>

### `PG-CFG-0006` — PostgREST JWT Secret Configuration Error

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 401` | **Stage:** Startup / REST Auth
- **Permalink:** https://fullspectra.io/~/err/PG-CFG-0006

**Nature:** PostgREST JWT verification failed because jwt_secret is missing or invalid for the target database slice.

**Common Causes:**
- Omitting jwt_secret under [databases.<name>.rest] or SPECTRA_PG__REST__JWT_SECRET.

**Remediation:**
- Configure a strong jwt_secret and explicit anon_role per database slice.

**Verification:** Send a signed JWT to the PostgREST endpoint and confirm HTTP 200.

---

<a id="pg-cfg-0007"></a>

### `PG-CFG-0007` — SQL Runner Write Queries Disabled

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 403` | **Stage:** HTTP 403 (SQL Runner)
- **Permalink:** https://fullspectra.io/~/err/PG-CFG-0007

**Nature:** The Admin SQL Runner rejected a write statement because admin.allow_write_queries defaults to false.

**Common Causes:**
- Executing INSERT/UPDATE/DELETE/DDL in the read-only SQL Runner.

**Remediation:**
- Keep read-only mode in production, or explicitly set admin.allow_write_queries = true in trusted environments.

**Verification:** Check the SQL Runner header label to confirm read-only vs. write-capable status.

---

<a id="pg-auth-0001"></a>

### `PG-AUTH-0001` — PostgreSQL Wire Role Not Permitted

- **Domain:** `auth` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** PGv3 Wire (SQLSTATE 28000)
- **Permalink:** https://fullspectra.io/~/err/PG-AUTH-0001

**Nature:** SpectraPG rejected a client PGv3 StartupMessage because the requested PostgreSQL user is not in the configured allowed_users list.

**Common Causes:**
- Client DATABASE_URL specifies a role not listed in allowed_users.

**Remediation:**
- Update DATABASE_URL to use an allowed role, or add the role to spectra-pg.toml.

**Verification:** Connect via psql using an allowed role and confirm Startup completes.

**Related:** [`PG-CFG-0002`](https://fullspectra.io/~/err/PG-CFG-0002), [`PG-REQ-0003`](https://fullspectra.io/~/err/PG-REQ-0003)

---

<a id="pg-req-0001"></a>

### `PG-REQ-0001` — PostgREST Query Compilation or Schema Validation Error

- **Domain:** `req` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 400` | **Stage:** HTTP 400 (PostgREST Compile)
- **Permalink:** https://fullspectra.io/~/err/PG-REQ-0001

**Nature:** SpectraPG's PostgREST compiler rejected the query because of an unknown column, missing foreign-key relationship for resource embedding, or malformed filter/payload.

**Common Causes:**
- Unknown column in select/filter/order query parameters.
- Embedded resource requested without a foreign-key constraint in pg_catalog.
- Malformed JSON body on POST/PATCH.

**Remediation:**
- Inspect GET /openapi.json to verify introspected tables, columns, and foreign keys.
- Reload catalog if a recent migration added the column or FK.

**Verification:** Re-issue the PostgREST request with valid column/FK names and confirm HTTP 200.

**Related:** [`PG-RUN-0004`](https://fullspectra.io/~/err/PG-RUN-0004)

---

<a id="pg-req-0002"></a>

### `PG-REQ-0002` — PostgreSQL v3.0 Wire Protocol Framing Error

- **Domain:** `req` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** PGv3 Wire (SQLSTATE 08P01)
- **Permalink:** https://fullspectra.io/~/err/PG-REQ-0002

**Nature:** SpectraPG received a malformed PostgreSQL v3.0 wire frame or unsupported startup protocol version.

**Common Causes:**
- Non-PostgreSQL client connected to port :6432.
- Corrupted wire frame length or invalid UTF-8 C-string.

**Remediation:**
- Verify clients targeting :6432 are standard PostgreSQL v3.0 drivers (psql, tokio-postgres, pg, psycopg).

**Verification:** Connect with psql and execute SELECT 1.

**Related:** [`PG-AUTH-0001`](https://fullspectra.io/~/err/PG-AUTH-0001)

---

<a id="pg-req-0003"></a>

### `PG-REQ-0003` — Unconfigured PostgreSQL Database Slice

- **Domain:** `req` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 404` | **Stage:** PGv3 3D000 / HTTP 404 (Multi-DB)
- **Permalink:** https://fullspectra.io/~/err/PG-REQ-0003

**Nature:** The requested database name is not configured in SpectraPG's isolated database registry (wildcards and implicit fallbacks are forbidden).

**Common Causes:**
- Typo in database name in DATABASE_URL, ?db=<name>, or /db/<name>/....
- Database was not declared under [databases.<name>] in spectra-pg.toml.

**Remediation:**
- Check GET /api/v1/status for configured database names.
- Declare the missing database explicitly under [databases.<name>] in spectra-pg.toml.

**Verification:** Retry targeting the configured database name and confirm connection succeeds.

**Related:** [`PG-CFG-0003`](https://fullspectra.io/~/err/PG-CFG-0003), [`PG-CFG-0004`](https://fullspectra.io/~/err/PG-CFG-0004)

---

<a id="pg-run-0001"></a>

### `PG-RUN-0001` — PostgreSQL Connection Pool Exhausted or Upstream Unreachable

- **Domain:** `run` | **Kind:** `error` | **Severity:** `critical` | **Retryable:** `true` | **HTTP Status:** `HTTP 503` | **Stage:** HTTP 503 / SQLSTATE 53300 (Pool)
- **Permalink:** https://fullspectra.io/~/err/PG-RUN-0001

**Nature:** SpectraPG could not check out a physical backend connection or the upstream PostgreSQL server rejected/dropped the connection.

**Common Causes:**
- All physical backend connections are busy or held by long idle-in-transaction sessions.
- Upstream PostgreSQL reached max_connections (53300) or is unreachable (08*).

**Remediation:**
- Check GET /api/v1/pools and GET /api/v1/alerts/idle-in-tx in SpectraConsole.
- Commit or roll back long-running transactions promptly, or tune pool_size.

**Verification:** Confirm waiting_clients returns to 0 in GET /api/v1/pools.

**Related:** [`PG-CFG-0002`](https://fullspectra.io/~/err/PG-CFG-0002), [`PG-RUN-0005`](https://fullspectra.io/~/err/PG-RUN-0005)

---

<a id="pg-run-0002"></a>

### `PG-RUN-0002` — PostgreSQL Integrity Constraint Violation

- **Domain:** `run` | **Kind:** `error` | **Severity:** `warning` | **Retryable:** `false` | **HTTP Status:** `HTTP 409` | **Stage:** HTTP 409 (SQLSTATE 23*)
- **Permalink:** https://fullspectra.io/~/err/PG-RUN-0002

**Nature:** Upstream PostgreSQL rejected the write because of a unique, foreign-key, check, or not-null constraint violation (SQLSTATE class 23).

**Common Causes:**
- Duplicate key value violates unique constraint (23505).
- Foreign key reference does not exist (23503) or NOT NULL column missing (23502).

**Remediation:**
- Check the SQLSTATE and PostgreSQL error message in the diagnostic payload.
- Use idempotent upsert semantics or supply valid referenced keys.

**Verification:** Retry with a valid payload and confirm HTTP 200/201.

**Related:** [`PG-REQ-0001`](https://fullspectra.io/~/err/PG-REQ-0001)

---

<a id="pg-run-0003"></a>

### `PG-RUN-0003` — PostgreSQL Permission or Row-Level Security Denied

- **Domain:** `run` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 403` | **Stage:** HTTP 403 (SQLSTATE 42501)
- **Permalink:** https://fullspectra.io/~/err/PG-RUN-0003

**Nature:** Upstream PostgreSQL denied the operation due to insufficient table/schema privileges or a Row-Level Security (RLS) policy violation (SQLSTATE 42501).

**Common Causes:**
- Missing GRANT SELECT/INSERT/UPDATE/DELETE for the active PostgreSQL role.
- Row-Level Security USING or WITH CHECK expression evaluated to false.

**Remediation:**
- Inspect the active role and RLS policies for the target table in PostgreSQL.
- Ensure the caller's JWT carries the expected role and subject claims.

**Verification:** Retry with an authorized JWT/role and confirm HTTP 200.

**Related:** [`PG-CFG-0006`](https://fullspectra.io/~/err/PG-CFG-0006)

---

<a id="pg-run-0004"></a>

### `PG-RUN-0004` — PostgreSQL Undefined Table, Column, or Function

- **Domain:** `run` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 404` | **Stage:** HTTP 404 (SQLSTATE 42P01/42703/42883)
- **Permalink:** https://fullspectra.io/~/err/PG-RUN-0004

**Nature:** Upstream PostgreSQL reported that the referenced relation, column, or RPC function does not exist in the target schema.

**Common Causes:**
- Pending database migration has not created the table/function yet.
- Table resides in a different schema than rest.db_schema.

**Remediation:**
- Run pending database migrations and verify the table exists in the configured db_schema.

**Verification:** Confirm the table appears in GET /openapi.json and retry the query.

**Related:** [`PG-REQ-0001`](https://fullspectra.io/~/err/PG-REQ-0001)

---

<a id="pg-run-0005"></a>

### `PG-RUN-0005` — PostgreSQL Query Execution Error or Statement Timeout

- **Domain:** `run` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `true` | **HTTP Status:** `HTTP 500` | **Stage:** HTTP 500/504 (Upstream SQL Error)
- **Permalink:** https://fullspectra.io/~/err/PG-RUN-0005

**Nature:** Upstream PostgreSQL returned an execution error or cancelled the query due to statement_timeout (SQLSTATE 57014).

**Common Causes:**
- Query exceeded statement_timeout (57014).
- Data type conversion error, division by zero, or internal PostgreSQL execution error.

**Remediation:**
- Open SpectraPG -> Errors in SpectraConsole and inspect the reconstructed SQL and SQLSTATE.
- Add an index or optimize the query if it hit statement_timeout.

**Verification:** Re-run the fixed query and confirm HTTP 200.

**Related:** [`PG-RUN-0001`](https://fullspectra.io/~/err/PG-RUN-0001), [`PG-RUN-0002`](https://fullspectra.io/~/err/PG-RUN-0002)

---

<a id="pg-sec-0001"></a>

### `PG-SEC-0001` — PGv3 Wire Disallowed User Rejected

- **Domain:** `sec` | **Kind:** `alert` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** PGv3 Wire Security Detection (V1)
- **Permalink:** https://fullspectra.io/~/err/PG-SEC-0001

**Nature:** A PGv3 wire client on :6432 attempted to connect as a user not listed in [databases.<name>].allowed_users and was rejected with FATAL 28000.

**Common Causes:**
- An unauthorized service or operator attempted to connect to SpectraPG :6432 with a disallowed role.
- A legitimate service's database user was omitted from allowed_users.

**Remediation:**
- Confirm :6432 has zero public ingress.
- Add authorized service roles to [databases.<name>].allowed_users if legitimate.

**Verification:** Confirm wire_auth_rejected stops incrementing in GET /api/v1/security/detections.

**Related:** [`PG-AUTH-0001`](https://fullspectra.io/~/err/PG-AUTH-0001), [`PG-SEC-0002`](https://fullspectra.io/~/err/PG-SEC-0002)

---

<a id="pg-sec-0002"></a>

### `PG-SEC-0002` — PGv3 Wire Unconfigured Database Rejected

- **Domain:** `sec` | **Kind:** `alert` | **Severity:** `warning` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** PGv3 Wire Security Detection (V1)
- **Permalink:** https://fullspectra.io/~/err/PG-SEC-0002

**Nature:** A PGv3 wire client requested a database name not configured in SpectraPG and was rejected with FATAL 3D000.

**Common Causes:**
- A client connected with a wrong database name or probed default database names like 'postgres'.

**Remediation:**
- Verify DATABASE_URL targets a configured [databases.<name>] entry and keep :6432 private.

**Verification:** Confirm wire_unknown_database remains 0 under normal traffic.

**Related:** [`PG-CFG-0003`](https://fullspectra.io/~/err/PG-CFG-0003), [`PG-SEC-0001`](https://fullspectra.io/~/err/PG-SEC-0001)

---

<a id="pg-sec-0003"></a>

### `PG-SEC-0003` — PostgREST Expired or Not-Yet-Valid JWT Rejected

- **Domain:** `sec` | **Kind:** `alert` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 401` | **Stage:** PostgREST Security Detection (V5)
- **Permalink:** https://fullspectra.io/~/err/PG-SEC-0003

**Nature:** spectrapg-rest rejected a Bearer JWT whose exp claim was in the past or nbf claim was in the future (outside the 60s clock skew leeway).

**Common Causes:**
- A client or attacker replayed an expired JWT against PostgREST :3000.
- Clock drift exceeded 60 seconds between the token issuer and SpectraPG.

**Remediation:**
- Keep :3000 strictly private behind SpectraGQL and verify NTP time synchronization.

**Verification:** Confirm valid, non-expired JWTs succeed and expired tokens are rejected.

**Related:** [`PG-CFG-0006`](https://fullspectra.io/~/err/PG-CFG-0006), [`PG-SEC-0004`](https://fullspectra.io/~/err/PG-SEC-0004)

---

<a id="pg-sec-0004"></a>

### `PG-SEC-0004` — PostgREST Privileged Superuser Role Blocked

- **Domain:** `sec` | **Kind:** `alert` | **Severity:** `critical` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** PostgREST Security Detection (V5)
- **Permalink:** https://fullspectra.io/~/err/PG-SEC-0004

**Nature:** spectrapg-rest blocked a JWT or X-Spectra-Role header attempting to execute SET LOCAL role with a privileged database superuser role (such as postgres, rds_superuser, or supabase_admin).

**Common Causes:**
- An attacker attempted to forge a superuser role claim against PostgREST.
- An IdP or upstream misconfigured the JWT role claim to 'postgres'.

**Remediation:**
- Ensure :3000 is strictly private behind SpectraGQL.
- Map application JWT roles to least-privilege PostgreSQL RLS roles (never superusers).

**Verification:** Confirm rest_denied_role_attempts remains 0 and RLS executes under least-privilege roles.

**Related:** [`PG-SEC-0003`](https://fullspectra.io/~/err/PG-SEC-0003), [`PG-SEC-0005`](https://fullspectra.io/~/err/PG-SEC-0005)

---

<a id="pg-sec-0005"></a>

### `PG-SEC-0005` — PostgREST Gateway-Trusted Direct Bypass Suspected

- **Domain:** `sec` | **Kind:** `alert` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** PostgREST Security Detection (V5)
- **Permalink:** https://fullspectra.io/~/err/PG-SEC-0005

**Nature:** A PostgREST request in Gateway-Trusted Mode (empty jwt_secret) arrived without an x-spectra-request-id header, indicating it may have bypassed SpectraGQL.

**Common Causes:**
- A client or internal service called SpectraPG :3000 directly instead of routing through SpectraGQL.

**Remediation:**
- Restrict :3000 network policies so only SpectraGQL can connect, or configure per-DB jwt_secret.

**Verification:** Confirm all PostgREST traffic arrives via SpectraGQL with x-spectra-request-id.

**Related:** [`PG-SEC-0004`](https://fullspectra.io/~/err/PG-SEC-0004)

---

<a id="pg-sec-0006"></a>

### `PG-SEC-0006` — Unauthorized SpectraPG Admin API Request

- **Domain:** `sec` | **Kind:** `alert` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 401` | **Stage:** Control-Plane Security Detection (V10)
- **Permalink:** https://fullspectra.io/~/err/PG-SEC-0006

**Nature:** SpectraPG rejected a request on :6433 due to a missing or invalid SPECTRA_PG_ADMIN_TOKEN (or unset token on a non-loopback bind).

**Common Causes:**
- Token mismatch between SpectraPG and SpectraConsole.
- Unauthenticated access attempt against a non-loopback :6433 listener.

**Remediation:**
- Configure SPECTRA_PG_ADMIN_TOKEN in both SpectraPG and SpectraConsole.

**Verification:** Confirm admin_auth_failures stops incrementing in GET /api/v1/security/detections.

**Related:** [`PG-CFG-0001`](https://fullspectra.io/~/err/PG-CFG-0001), [`PG-SEC-0007`](https://fullspectra.io/~/err/PG-SEC-0007)

---

<a id="pg-sec-0007"></a>

### `PG-SEC-0007` — Quarantined SpectraPG Embedded UI Hit

- **Domain:** `sec` | **Kind:** `alert` | **Severity:** `info` | **Retryable:** `false` | **HTTP Status:** `HTTP 404` | **Stage:** Control-Plane Security Detection (V10)
- **Permalink:** https://fullspectra.io/~/err/PG-SEC-0007

**Nature:** A request hit /, /ui, /admin, or /dashboard on :6433 while admin.enable_ui = false and received HTTP 404.

**Common Causes:**
- An operator or scanner navigated directly to the quarantined embedded UI.

**Remediation:**
- Direct operators to SpectraConsole and keep :6433 private.

**Verification:** Confirm admin_quarantine_hits remains low.

**Related:** [`PG-SEC-0006`](https://fullspectra.io/~/err/PG-SEC-0006)

---

<a id="pg-ha-0001"></a>

### `PG-HA-0001` — Invalid HA Upstream Configuration

- **Domain:** `ha` | **Kind:** `error` | **Severity:** `critical` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** Startup (HA Validation)
- **Permalink:** https://fullspectra.io/~/err/PG-HA-0001

**Nature:** SpectraPG failed startup validation for a database's [ha] section due to an invalid mode, insufficient upstreams, or mismatched HTTP probe endpoints.

**Common Causes:**
- patroni_endpoints / http_endpoints length does not match upstreams length.
- Fewer than 2 upstreams were configured for patroni or http_probe mode.
- An upstream URL or HTTP probe endpoint failed URL parsing.

**Remediation:**
- Ensure upstreams and patroni_endpoints/http_endpoints match 1:1 in order and count (>= 2 for patroni/http_probe, >= 1 for sql_probe).
- Verify every upstream begins with postgresql:// or postgres:// and every HTTP endpoint begins with http://.

**Verification:** Restart SpectraPG and confirm GET /api/v1/ha?db=<name> returns HTTP 200.

**Related:** [`PG-CFG-0002`](https://fullspectra.io/~/err/PG-CFG-0002), [`PG-CFG-0005`](https://fullspectra.io/~/err/PG-CFG-0005)

---

<a id="pg-ha-0002"></a>

### `PG-HA-0002` — Primary Switchover Initiated

- **Domain:** `ha` | **Kind:** `alert` | **Severity:** `info` | **Retryable:** `true` | **HTTP Status:** `N/A` | **Stage:** Runtime (HA Switchover)
- **Permalink:** https://fullspectra.io/~/err/PG-HA-0002

**Nature:** SpectraPG detected a primary topology change or reactive demotion signal (SQLSTATE 25006, 57P01, or upstream TCP failure) and engaged the zero-drop switchover hold gate.

**Common Causes:**
- Planned Patroni switchover or rolling maintenance.
- Automatic failover triggered by primary crash or demotion (SQLSTATE 25006 / 57P01).
- Upstream network partition or TCP reset.

**Remediation:**
- Monitor GET /api/v1/ha?db=<name> and spectrapg_ha_state until the cluster returns to healthy.
- If switchovers recur unexpectedly, inspect Patroni/etcd or PostgreSQL replication logs.

**Verification:** Confirm PG-HA-0006 is logged and spectrapg_ha_state returns to 0 (healthy).

**Related:** [`PG-HA-0003`](https://fullspectra.io/~/err/PG-HA-0003), [`PG-HA-0006`](https://fullspectra.io/~/err/PG-HA-0006)

---

<a id="pg-ha-0003"></a>

### `PG-HA-0003` — HA Failover Hold Timeout Exceeded

- **Domain:** `ha` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `true` | **HTTP Status:** `HTTP 503` | **Stage:** Runtime (HA Failover Timeout)
- **Permalink:** https://fullspectra.io/~/err/PG-HA-0003

**Nature:** SpectraPG held incoming transactions for failover_hold_timeout_ms without discovering a healthy, writable PostgreSQL primary and returned SQLSTATE 57P03 (cannot_connect_now).

**Common Causes:**
- Consensus store (etcd/Consul) lost quorum so no standby was promoted.
- All configured PostgreSQL upstreams are unreachable or still in recovery.
- failover_hold_timeout_ms is shorter than the cluster's promotion duration.

**Remediation:**
- Inspect cluster state via GET /api/v1/ha?db=<name> or SHOW HA on the wire admin console.
- Restore primary/quorum health or trigger POST /api/v1/ha/reprobe?db=<name> once a leader is elected.

**Verification:** Confirm spectrapg_ha_state returns to 0 (healthy) and new queries succeed.

**Related:** [`PG-HA-0002`](https://fullspectra.io/~/err/PG-HA-0002), [`PG-HA-0004`](https://fullspectra.io/~/err/PG-HA-0004)

---

<a id="pg-alt-0001"></a>

### `PG-ALT-0001` — N+1 Query Burst Detected

- **Domain:** `alt` | **Kind:** `alert` | **Severity:** `warning` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** Observability Alert (N+1 Burst)
- **Permalink:** https://fullspectra.io/~/err/PG-ALT-0001

**Nature:** SpectraPG detected repeated identical SELECT statements from the same client within a single transaction or short burst window.

**Common Causes:**
- GraphQL resolver or ORM lazy-loading executes one SELECT per parent row in a loop.

**Remediation:**
- Replace per-item SELECT queries with a batched WHERE id = ANY($1) query or DataLoader.
- Follow the correlated trace_id in SpectraConsole to locate the triggering GraphQL/Fluxcell operation.

**Verification:** Re-run the operation and confirm no new PG-ALT-0001 alert appears in /api/v1/alerts/n-plus-one.

**Related:** [`PG-ALT-0004`](https://fullspectra.io/~/err/PG-ALT-0004)

---

<a id="pg-ha-0004"></a>

### `PG-HA-0004` — HA Split-Brain Guard Refused Read-Only Candidate

- **Domain:** `ha` | **Kind:** `warning` | **Severity:** `warning` | **Retryable:** `true` | **HTTP Status:** `N/A` | **Stage:** Runtime (HA Split-Brain Guard)
- **Permalink:** https://fullspectra.io/~/err/PG-HA-0004

**Nature:** A candidate upstream reported Primary via HTTP probe, but SpectraPG's direct PostgreSQL handshake verified pg_is_in_recovery() = true or transaction_read_only = on and refused to route writes to it.

**Common Causes:**
- Transient race during standby promotion before PostgreSQL finishes recovery.
- patroni_endpoints and upstreams are mapped out of order in spectra-pg.toml.
- Upstream PostgreSQL has default_transaction_read_only = on.

**Remediation:**
- Verify patroni_endpoints[i] corresponds to the exact same host as upstreams[i].
- Confirm SELECT pg_is_in_recovery(), current_setting('transaction_read_only') on the promoted node.

**Verification:** Confirm GET /api/v1/ha?db=<name> reports the true writable primary as healthy.

**Related:** [`PG-HA-0001`](https://fullspectra.io/~/err/PG-HA-0001), [`PG-HA-0003`](https://fullspectra.io/~/err/PG-HA-0003)

---

<a id="pg-alt-0002"></a>

### `PG-ALT-0002` — Idle-in-Transaction Bottleneck Detected

- **Domain:** `alt` | **Kind:** `alert` | **Severity:** `warning` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** Observability Alert (Idle in Tx)
- **Permalink:** https://fullspectra.io/~/err/PG-ALT-0002

**Nature:** A client held an open PostgreSQL transaction idle past idle_in_tx_warn_ms, pinning a physical backend connection and blocking transaction pooling.

**Common Causes:**
- Application performed network I/O, sleep, or slow computation while holding an open database transaction.

**Remediation:**
- Shorten transaction scope to pure database reads/writes so SpectraPG can return the backend to the pool.
- Inspect the subsequent_sql and trace_id in SpectraConsole -> Alerts -> Idle in Tx.

**Verification:** Confirm idle_duration_ms drops below threshold and no new PG-ALT-0002 alerts fire.

**Related:** [`PG-ALT-0005`](https://fullspectra.io/~/err/PG-ALT-0005), [`PG-RUN-0001`](https://fullspectra.io/~/err/PG-RUN-0001)

---

<a id="pg-ha-0005"></a>

### `PG-HA-0005` — No Eligible Read Replica Available; Fell Back to Primary

- **Domain:** `ha` | **Kind:** `warning` | **Severity:** `warning` | **Retryable:** `true` | **HTTP Status:** `N/A` | **Stage:** Runtime (HA Replica Fallback)
- **Permalink:** https://fullspectra.io/~/err/PG-HA-0005

**Nature:** All configured read standbys were unreachable or exceeded max_replica_lag_bytes, so SpectraPG automatically routed read traffic to the active Primary.

**Common Causes:**
- Standby WAL replay lag exceeded max_replica_lag_bytes.
- All standby nodes are offline or undergoing maintenance.

**Remediation:**
- Inspect per-node lag_bytes in GET /api/v1/ha?db=<name> or spectrapg_ha_replica_lag_bytes.
- Check PostgreSQL streaming replication status on the primary (pg_stat_replication).

**Verification:** Confirm at least one replica shows role = replica with lag_bytes <= max_replica_lag_bytes.

**Related:** [`PG-HA-0002`](https://fullspectra.io/~/err/PG-HA-0002)

---

<a id="pg-alt-0003"></a>

### `PG-ALT-0003` — Column Wire Payload Bloat Detected

- **Domain:** `alt` | **Kind:** `alert` | **Severity:** `warning` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** Observability Alert (Payload Bloat)
- **Permalink:** https://fullspectra.io/~/err/PG-ALT-0003

**Nature:** A single PostgreSQL DataRow column exceeded bloat_column_warn_bytes (default 64 KB) over the wire.

**Common Causes:**
- Unprojected SELECT * fetching large JSONB blobs, base64 assets, or full text documents.

**Remediation:**
- Select explicit columns instead of SELECT *, or offload large binary payloads to object storage.

**Verification:** Re-run the query and confirm column_bytes stays under bloat_column_warn_bytes.

**Related:** [`PG-ALT-0004`](https://fullspectra.io/~/err/PG-ALT-0004)

---

<a id="pg-ha-0006"></a>

### `PG-HA-0006` — Primary Switchover Completed Cleanly

- **Domain:** `ha` | **Kind:** `alert` | **Severity:** `info` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** Runtime (HA Switchover)
- **Permalink:** https://fullspectra.io/~/err/PG-HA-0006

**Nature:** SpectraPG verified the newly promoted writable Primary, swapped the active upstream generation, pre-warmed idle connections, and resumed held transactions.

**Common Causes:**
- A planned switchover or automatic failover completed successfully.

**Remediation:**
- No action required.

**Verification:** Confirm GET /api/v1/ha?db=<name> reports state = healthy on the new primary.

**Related:** [`PG-HA-0002`](https://fullspectra.io/~/err/PG-HA-0002)

---

<a id="pg-alt-0004"></a>

### `PG-ALT-0004` — Slow SELECT Query — Shadow EXPLAIN Candidate

- **Domain:** `alt` | **Kind:** `alert` | **Severity:** `warning` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** Observability Alert (Slow Query)
- **Permalink:** https://fullspectra.io/~/err/PG-ALT-0004

**Nature:** A SELECT statement exceeded slow_query_ms (default 100 ms) and was captured as a Shadow EXPLAIN (ANALYZE, BUFFERS) candidate.

**Common Causes:**
- Missing composite or covering index on filter/join predicates.
- Stale table statistics or unbounded table scan.

**Remediation:**
- Execute the candidate explain_sql in SpectraPG SQL Runner (read-only) to inspect buffer hits and scan nodes.
- Add the appropriate index or tighten query filters.

**Verification:** Confirm query latency drops below slow_query_ms in SpectraPG -> Queries.

**Related:** [`PG-ALT-0001`](https://fullspectra.io/~/err/PG-ALT-0001), [`PG-ALT-0003`](https://fullspectra.io/~/err/PG-ALT-0003), [`PG-RUN-0005`](https://fullspectra.io/~/err/PG-RUN-0005)

---

<a id="pg-alt-0005"></a>

### `PG-ALT-0005` — Connection Pool Saturation — Clients Waiting

- **Domain:** `alt` | **Kind:** `alert` | **Severity:** `critical` | **Retryable:** `true` | **HTTP Status:** `N/A` | **Stage:** Observability Alert (Pool Saturation)
- **Permalink:** https://fullspectra.io/~/err/PG-ALT-0005

**Nature:** All physical backend connections in a database slice are active and incoming clients are queued waiting for a backend checkout.

**Common Causes:**
- Traffic spike exceeding pool_size.
- Long-running queries or idle transactions pinning backend connections.

**Remediation:**
- Inspect GET /api/v1/pools for waiting_clients and active_backends.
- Resolve slow queries/idle transactions or tune pool_size within PostgreSQL max_connections.

**Verification:** Confirm waiting_clients returns to 0 in GET /api/v1/pools.

**Related:** [`PG-RUN-0001`](https://fullspectra.io/~/err/PG-RUN-0001), [`PG-ALT-0002`](https://fullspectra.io/~/err/PG-ALT-0002), [`PG-ALT-0004`](https://fullspectra.io/~/err/PG-ALT-0004)

---

<a id="pg-alt-0006"></a>

### `PG-ALT-0006` — Catalog LISTEN/NOTIFY Watcher Disconnected

- **Domain:** `alt` | **Kind:** `alert` | **Severity:** `warning` | **Retryable:** `true` | **HTTP Status:** `N/A` | **Stage:** Observability Alert (Catalog Watcher)
- **Permalink:** https://fullspectra.io/~/err/PG-ALT-0006

**Nature:** SpectraPG's background pg_catalog LISTEN/NOTIFY schema reload connection failed or dropped and is backing off to reconnect.

**Common Causes:**
- Upstream PostgreSQL restarted or idle connection was terminated by a network proxy.

**Remediation:**
- Confirm upstream PostgreSQL is reachable; SpectraPG automatically reconnects with exponential backoff.

**Verification:** Confirm SpectraPG logs report live pg_catalog schema snapshot loaded.

**Related:** [`PG-CFG-0002`](https://fullspectra.io/~/err/PG-CFG-0002), [`PG-REQ-0001`](https://fullspectra.io/~/err/PG-REQ-0001)

