# SQL Comment Based Tracing (SQLCommenter / OpenTelemetry / Marginalia)

SpectraPG natively supports **SQL comment based tracing** alongside **Tier 1 Zero-Touch Causal Fingerprinting** and **Transaction-Scoped `SET LOCAL` / `set_config`**, allowing existing applications and ORMs to achieve 100% deterministic query correlation—including parameterless autocommit `SELECT` queries—with **zero extra database round-trips**.

---

## How It Works

1. **SpectraGQL** injects both `x-spectra-request-id` (monotonic UUIDv7) and a W3C Trace Context `traceparent` header (`00-<32-hex-uuidv7>-<16-hex-parent-id>-01`) on every proxied upstream request.
2. Your upstream service or ORM embeds a top-level SQL block comment in outgoing queries:
   ```sql
   /* traceparent='00-0195a0b1c2d37e4f8a9b0c1d2e3f4a5b-8a9b0c1d2e3f4a5b-01', operation='ListWidgets' */
   SELECT id, name FROM widgets LIMIT 20
   ```
3. **SpectraPG** passively parses the comment off the hot path:
   * Canonicalizes W3C `traceparent` (or bare 32-hex UUIDs) back to the lowercase hyphenated UUIDv7 (`0195a0b1-c2d3-7e4f-8a9b-0c1d2e3f4a5b`) so **SpectraConsole** stitches SpectraGQL + SpectraFlux + SpectraPG automatically.
   * Strips block comments before hashing `SPECTRA_<hash>` **and** before forwarding `Parse` frames to PostgreSQL backends—preserving 100% global prepared statement cache hit rates while keeping `pg_prepared_statements` trace-neutral.
   * Ignores `/* ... */` inside single-quoted (`'...'`) and dollar-quoted (`$$...$$`) SQL string literals to prevent user-input trace spoofing.
   * Preserves full N+1 burst detection, Shadow `EXPLAIN`, and `ignore_sql_prefixes` filtering even when comments appear at the start of a query.

---

## Supported Tag Keys & Syntax

SpectraPG supports both **Google SQLCommenter / OpenTelemetry** (`key='val'`, percent-decoded) and **Rails `query_log_tags` / Marginalia** (`key:val`) formats in leading or trailing `/* ... */` comments:

| Field in `CorrelatedContext` | Recognized Tag Keys (priority order) |
| :--- | :--- |
| `trace_id` | `traceparent` (canonicalized to UUIDv7), `trace_id` |
| `operation_name` | `operation`, `controller` + `action` (`<controller>.<action>`), `action`, `route` |
| `service` | `service`, `application`, PG startup `application_name` |

> **Security Note:** Never interpolate untrusted user input directly into SQL comments. Always validate `traceparent` against `/^[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$/i` (or `x-spectra-request-id` as a strict UUID) before embedding.

---

## Upstream & ORM Recipes

### 1. Node.js / TypeScript (`pg`, `postgres.js`, Drizzle, Knex)
Use `AsyncLocalStorage` in HTTP middleware to capture `traceparent` (or `x-spectra-request-id`), then prepend the comment in your query wrapper:

```ts
import { AsyncLocalStorage } from "node:async_hooks";

const TRACE_RE = /^[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$/i;
export const traceStore = new AsyncLocalStorage<{ traceparent: string; op?: string }>();

// HTTP middleware
export function traceMiddleware(req, _res, next) {
  const tp = String(req.headers["traceparent"] ?? "");
  if (TRACE_RE.test(tp)) {
    return traceStore.run({ traceparent: tp, op: req.path }, next);
  }
  next();
}

// DB query wrapper (~5 lines)
export function tracedQuery(pool, sql: string, params?: unknown[]) {
  const ctx = traceStore.getStore();
  const tagged = ctx
    ? `/* traceparent='${ctx.traceparent}',operation='${encodeURIComponent(ctx.op ?? "query")}' */ ${sql}`
    : sql;
  return pool.query(tagged, params);
}
```

### 2. Prisma
Enable Prisma's built-in OpenTelemetry / SQLCommenter plugin (`@prisma/sqlcommenter` or `@prisma/instrumentation`). As long as your HTTP server propagates the incoming W3C `traceparent` header into the active OpenTelemetry context, Prisma automatically appends `/* traceparent='...' */` to every query with zero manual SQL wrapping.

### 3. Python (`psycopg3`, SQLAlchemy, Django)
With OpenTelemetry Python instrumentation, enable SQLCommenter via environment variable:
```bash
export OTEL_PYTHON_PSYCOPG_ENABLE_COMMENTER=true
export OTEL_PYTHON_SQLALCHEMY_ENABLE_COMMENTER=true
```
For Django, install `google-cloud-sqlcommenter` (or `opentelemetry-instrumentation-django`) and add `google.cloud.sqlcommenter.django.middleware.SqlCommenter` to `MIDDLEWARE`.

### 4. Ruby on Rails (ActiveRecord)
Rails 7+ includes native SQL comment tagging via `query_log_tags`:
```ruby
config.active_record.query_log_tags_enabled = true
config.active_record.query_log_tags = [
  :application,
  :controller,
  :action,
  { traceparent: -> { Current.traceparent } }
]
```

### 5. Rust (`sqlx` / `tokio-postgres`)
* **Inside explicit transactions (recommended for `sqlx`):** Use transaction-scoped `set_config` so `sqlx`'s client-side prepared statement cache stays 100% hot:
  ```rust
  sqlx::query("SELECT set_config('request.spectra.trace_id', $1, true)")
      .bind(&traceparent)
      .execute(&mut *tx)
      .await?;
  ```
* **For autocommit read queries without a transaction:** Use `sqlx::query(&format!("/* traceparent='{tp}' */ SELECT ...")).persistent(false)` so the comment correlates in 1 round-trip without growing `sqlx`'s client-side prepared statement cache.
