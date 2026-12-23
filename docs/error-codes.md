<!-- GENERATED FROM ../../diagnostics/catalog.toml — DO NOT EDIT BY HAND -->
# SpectraPG Diagnostic & Error Code Reference

Canonical diagnostic catalog (`spectra.diagnostic-catalog/v1`) for **SpectraPG** (`PG-*`). Every code has an immutable permalink under `https://fullspectra.io/x/err/<CODE>`.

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

---

<a id="pg-cfg-0001"></a>

### `PG-CFG-0001` — Admin API Token Required or Invalid

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 401` | **Stage:** HTTP 401 (Admin API)
- **Permalink:** https://fullspectra.io/x/err/PG-CFG-0001

**Nature:** SpectraPG rejected a request to :6433 /api/v1/* with HTTP 401 Unauthorized because SPECTRA_PG_ADMIN_TOKEN is active and the caller's Bearer token was missing or mismatched.

**Common Causes:**
- SPECTRA_PG_ADMIN_TOKEN is set on SpectraPG, but missing on SpectraConsole (SC-CFG-0001).
- Token mismatch between SpectraPG and SpectraConsole (SC-CFG-0002).

**Remediation:**
- Set SPECTRA_PG_ADMIN_TOKEN to the exact same value on both SpectraPG and SpectraConsole, then restart SpectraConsole.

**Verification:** Open SpectraPG -> Pools & Cache in SpectraConsole and confirm pool metrics load.

**Related:** [`SC-CFG-0001`](https://fullspectra.io/x/err/SC-CFG-0001), [`SC-CFG-0002`](https://fullspectra.io/x/err/SC-CFG-0002)

---

<a id="pg-cfg-0002"></a>

### `PG-CFG-0002` — Invalid or Missing Upstream Database URL

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `critical` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** Startup (Pool Init)
- **Permalink:** https://fullspectra.io/x/err/PG-CFG-0002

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
- **Permalink:** https://fullspectra.io/x/err/PG-CFG-0003

**Nature:** A configured database slice name in spectra-pg.toml is empty or uses the forbidden wildcard '*'.

**Common Causes:**
- Attempting to configure a catch-all wildcard database pool.

**Remediation:**
- Declare every PostgreSQL database explicitly under [databases.<name>].

**Verification:** Restart SpectraPG and confirm all expected database names appear in /api/v1/status.

**Related:** [`PG-CFG-0004`](https://fullspectra.io/x/err/PG-CFG-0004)

---

<a id="pg-cfg-0004"></a>

### `PG-CFG-0004` — Missing Explicit Database Selector

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 400` | **Stage:** HTTP 400 (Multi-DB API)
- **Permalink:** https://fullspectra.io/x/err/PG-CFG-0004

**Nature:** A multi-database SpectraPG instance received an Admin or PostgREST request without specifying which database slice to target.

**Common Causes:**
- Calling /api/v1/queries without ?db=<name> or PostgREST without /db/<name>/... or X-Spectra-Database.

**Remediation:**
- Pass ?db=<name> on Admin API calls (SpectraConsole attaches this automatically via the DB dropdown).

**Verification:** Re-issue the request with ?db=<name> and verify HTTP 200.

**Related:** [`PG-CFG-0003`](https://fullspectra.io/x/err/PG-CFG-0003)

---

<a id="pg-cfg-0005"></a>

### `PG-CFG-0005` — Invalid TOML Configuration

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `critical` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** Startup (Config Parse)
- **Permalink:** https://fullspectra.io/x/err/PG-CFG-0005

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
- **Permalink:** https://fullspectra.io/x/err/PG-CFG-0006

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
- **Permalink:** https://fullspectra.io/x/err/PG-CFG-0007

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
- **Permalink:** https://fullspectra.io/x/err/PG-AUTH-0001

**Nature:** SpectraPG rejected a client PGv3 StartupMessage because the requested PostgreSQL user is not in the configured allowed_users list.

**Common Causes:**
- Client DATABASE_URL specifies a role not listed in allowed_users.

**Remediation:**
- Update DATABASE_URL to use an allowed role, or add the role to spectra-pg.toml.

**Verification:** Connect via psql using an allowed role and confirm Startup completes.

**Related:** [`PG-CFG-0002`](https://fullspectra.io/x/err/PG-CFG-0002), [`PG-REQ-0003`](https://fullspectra.io/x/err/PG-REQ-0003)

---

<a id="pg-req-0001"></a>

### `PG-REQ-0001` — PostgREST Query Compilation or Schema Validation Error

- **Domain:** `req` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 400` | **Stage:** HTTP 400 (PostgREST Compile)
- **Permalink:** https://fullspectra.io/x/err/PG-REQ-0001

**Nature:** SpectraPG's PostgREST compiler rejected the query because of an unknown column, missing foreign-key relationship for resource embedding, or malformed filter/payload.

**Common Causes:**
- Unknown column in select/filter/order query parameters.
- Embedded resource requested without a foreign-key constraint in pg_catalog.
- Malformed JSON body on POST/PATCH.

**Remediation:**
- Inspect GET /openapi.json to verify introspected tables, columns, and foreign keys.
- Reload catalog if a recent migration added the column or FK.

**Verification:** Re-issue the PostgREST request with valid column/FK names and confirm HTTP 200.

**Related:** [`PG-RUN-0004`](https://fullspectra.io/x/err/PG-RUN-0004)

---

<a id="pg-req-0002"></a>

### `PG-REQ-0002` — PostgreSQL v3.0 Wire Protocol Framing Error

- **Domain:** `req` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** PGv3 Wire (SQLSTATE 08P01)
- **Permalink:** https://fullspectra.io/x/err/PG-REQ-0002

**Nature:** SpectraPG received a malformed PostgreSQL v3.0 wire frame or unsupported startup protocol version.

**Common Causes:**
- Non-PostgreSQL client connected to port :6432.
- Corrupted wire frame length or invalid UTF-8 C-string.

**Remediation:**
- Verify clients targeting :6432 are standard PostgreSQL v3.0 drivers (psql, tokio-postgres, pg, psycopg).

**Verification:** Connect with psql and execute SELECT 1.

**Related:** [`PG-AUTH-0001`](https://fullspectra.io/x/err/PG-AUTH-0001)

---

<a id="pg-req-0003"></a>

### `PG-REQ-0003` — Unconfigured PostgreSQL Database Slice

- **Domain:** `req` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 404` | **Stage:** PGv3 3D000 / HTTP 404 (Multi-DB)
- **Permalink:** https://fullspectra.io/x/err/PG-REQ-0003

**Nature:** The requested database name is not configured in SpectraPG's isolated database registry (wildcards and implicit fallbacks are forbidden).

**Common Causes:**
- Typo in database name in DATABASE_URL, ?db=<name>, or /db/<name>/....
- Database was not declared under [databases.<name>] in spectra-pg.toml.

**Remediation:**
- Check GET /api/v1/status for configured database names.
- Declare the missing database explicitly under [databases.<name>] in spectra-pg.toml.

**Verification:** Retry targeting the configured database name and confirm connection succeeds.

**Related:** [`PG-CFG-0003`](https://fullspectra.io/x/err/PG-CFG-0003), [`PG-CFG-0004`](https://fullspectra.io/x/err/PG-CFG-0004)

---

<a id="pg-run-0001"></a>

### `PG-RUN-0001` — PostgreSQL Connection Pool Exhausted or Upstream Unreachable

- **Domain:** `run` | **Kind:** `error` | **Severity:** `critical` | **Retryable:** `true` | **HTTP Status:** `HTTP 503` | **Stage:** HTTP 503 / SQLSTATE 53300 (Pool)
- **Permalink:** https://fullspectra.io/x/err/PG-RUN-0001

**Nature:** SpectraPG could not check out a physical backend connection or the upstream PostgreSQL server rejected/dropped the connection.

**Common Causes:**
- All physical backend connections are busy or held by long idle-in-transaction sessions.
- Upstream PostgreSQL reached max_connections (53300) or is unreachable (08*).

**Remediation:**
- Check GET /api/v1/pools and GET /api/v1/alerts/idle-in-tx in SpectraConsole.
- Commit or roll back long-running transactions promptly, or tune pool_size.

**Verification:** Confirm waiting_clients returns to 0 in GET /api/v1/pools.

**Related:** [`PG-CFG-0002`](https://fullspectra.io/x/err/PG-CFG-0002), [`PG-RUN-0005`](https://fullspectra.io/x/err/PG-RUN-0005)

---

<a id="pg-run-0002"></a>

### `PG-RUN-0002` — PostgreSQL Integrity Constraint Violation

- **Domain:** `run` | **Kind:** `error` | **Severity:** `warning` | **Retryable:** `false` | **HTTP Status:** `HTTP 409` | **Stage:** HTTP 409 (SQLSTATE 23*)
- **Permalink:** https://fullspectra.io/x/err/PG-RUN-0002

**Nature:** Upstream PostgreSQL rejected the write because of a unique, foreign-key, check, or not-null constraint violation (SQLSTATE class 23).

**Common Causes:**
- Duplicate key value violates unique constraint (23505).
- Foreign key reference does not exist (23503) or NOT NULL column missing (23502).

**Remediation:**
- Check the SQLSTATE and PostgreSQL error message in the diagnostic payload.
- Use idempotent upsert semantics or supply valid referenced keys.

**Verification:** Retry with a valid payload and confirm HTTP 200/201.

**Related:** [`PG-REQ-0001`](https://fullspectra.io/x/err/PG-REQ-0001)

---

<a id="pg-run-0003"></a>

### `PG-RUN-0003` — PostgreSQL Permission or Row-Level Security Denied

- **Domain:** `run` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 403` | **Stage:** HTTP 403 (SQLSTATE 42501)
- **Permalink:** https://fullspectra.io/x/err/PG-RUN-0003

**Nature:** Upstream PostgreSQL denied the operation due to insufficient table/schema privileges or a Row-Level Security (RLS) policy violation (SQLSTATE 42501).

**Common Causes:**
- Missing GRANT SELECT/INSERT/UPDATE/DELETE for the active PostgreSQL role.
- Row-Level Security USING or WITH CHECK expression evaluated to false.

**Remediation:**
- Inspect the active role and RLS policies for the target table in PostgreSQL.
- Ensure the caller's JWT carries the expected role and subject claims.

**Verification:** Retry with an authorized JWT/role and confirm HTTP 200.

**Related:** [`PG-CFG-0006`](https://fullspectra.io/x/err/PG-CFG-0006)

---

<a id="pg-run-0004"></a>

### `PG-RUN-0004` — PostgreSQL Undefined Table, Column, or Function

- **Domain:** `run` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 404` | **Stage:** HTTP 404 (SQLSTATE 42P01/42703/42883)
- **Permalink:** https://fullspectra.io/x/err/PG-RUN-0004

**Nature:** Upstream PostgreSQL reported that the referenced relation, column, or RPC function does not exist in the target schema.

**Common Causes:**
- Pending database migration has not created the table/function yet.
- Table resides in a different schema than rest.db_schema.

**Remediation:**
- Run pending database migrations and verify the table exists in the configured db_schema.

**Verification:** Confirm the table appears in GET /openapi.json and retry the query.

**Related:** [`PG-REQ-0001`](https://fullspectra.io/x/err/PG-REQ-0001)

---

<a id="pg-run-0005"></a>

### `PG-RUN-0005` — PostgreSQL Query Execution Error or Statement Timeout

- **Domain:** `run` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `true` | **HTTP Status:** `HTTP 500` | **Stage:** HTTP 500/504 (Upstream SQL Error)
- **Permalink:** https://fullspectra.io/x/err/PG-RUN-0005

**Nature:** Upstream PostgreSQL returned an execution error or cancelled the query due to statement_timeout (SQLSTATE 57014).

**Common Causes:**
- Query exceeded statement_timeout (57014).
- Data type conversion error, division by zero, or internal PostgreSQL execution error.

**Remediation:**
- Open SpectraPG -> Errors in SpectraConsole and inspect the reconstructed SQL and SQLSTATE.
- Add an index or optimize the query if it hit statement_timeout.

**Verification:** Re-run the fixed query and confirm HTTP 200.

**Related:** [`PG-RUN-0001`](https://fullspectra.io/x/err/PG-RUN-0001), [`PG-RUN-0002`](https://fullspectra.io/x/err/PG-RUN-0002)

