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

