# SpectraPG

<p align="center">
  <img src="assets/spectrapg_logo.svg" alt="SpectraPG Logo" width="220" />
</p>

<p align="center">
  <strong>Standalone-First PGv3 Wire Transaction Pooler, Global Prepared Statement Coordinator, Off-Hot-Path Observability Tap &amp; PostgREST Engine</strong><br>
  <em>Zero-touch 100% PgBouncer-compatible PostgreSQL proxy and execution appliance with progressive Spectra ecosystem correlation.</em>
</p>

<p align="center">
  <a href="#license"><img src="https://img.shields.io/badge/License-MIT%2FApache--2.0-blue.svg" alt="License: MIT OR Apache-2.0" /></a>
  <a href="https://www.rust-lang.org/"><img src="https://img.shields.io/badge/rust-2024%20edition-orange.svg" alt="Rust Edition" /></a>
  <a href="https://www.postgresql.org/"><img src="https://img.shields.io/badge/wire-PGv3%20%2B%20PostgREST-2E7DFF.svg" alt="PGv3 + PostgREST" /></a>
  <a href="https://github.com/brainendeavor/SpectraGQL"><img src="https://img.shields.io/badge/gateway-SpectraGQL-00F0FF.svg" alt="SpectraGQL Companion" /></a>
  <a href="https://github.com/brainendeavor/SpectraFlux"><img src="https://img.shields.io/badge/chassis-SpectraFlux-FF5500.svg" alt="SpectraFlux Companion" /></a>
</p>

---

`SpectraPG` is a single-binary, zero-touch PostgreSQL proxy and execution engine built in Rust (Edition 2024). Any application, ORM (`Prisma`, `Kysely`, `Drizzle`, `SQLAlchemy`, `tokio-postgres`, `sqlx`, `pgx`), or CLI tool (`psql`) can point its `DATABASE_URL` at `SpectraPG` (`:6432`) as a 100% drop-in `PgBouncer` replacement—requiring **zero application code changes, zero SQL comment tags, and zero dependency on `SpectraGQL` or `SpectraFlux`**.

When paired with `SpectraGQL` and/or `SpectraFlux`, `SpectraPG` progressively enhances its telemetry to correlate GraphQL operations and Fluxcell event sagas down to the exact SQL queries on the wire.

---

## Key Capabilities

1. **Smart PGv3 Transaction Pooler (`:6432`)**
   - Multiplexes thousands of client connections onto a compact pool of physical PostgreSQL connections, releasing backends immediately upon receiving `ReadyForQuery ('Z')` with status `'I'` (`Idle`).
   - Preserves session-level `SET` variables (`TimeZone`, `search_path`, `application_name`, `role`) across transaction checkouts.
   - Supports standard `PgBouncer` administrative commands (`SHOW POOLS`, `SHOW STATS`, `SHOW CLIENTS`, `SHOW SERVERS`, `SHOW DATABASES`, `SHOW HA`, `SHOW VERSION`, `PAUSE`, `RESUME`, `RELOAD`) when connected to the virtual `spectrapg` or `pgbouncer` database.

2. **Global Prepared Statement Remapper (`SPECTRA_<hash>`)**
   - Intercepts Extended Query Protocol `Parse ('P')`, `Describe ('D')`, `Bind ('B')`, and `Close ('C')` frames.
   - Normalizes SQL text and hashes `(normalized_sql, param_oids)` into a deterministic global identifier (`SPECTRA_<16_hex>`).
   - Shares prepared statements across **all client connections and worker processes**—eliminating redundant PostgreSQL parse/plan overhead and fixing traditional transaction-pooling prepared statement collisions automatically.

3. **Off-Hot-Path Wire Observability & Standalone Diagnostics (`:6433`)**
   - Clones zero-copy `Bytes` slices (`O(1)` reference-count bump) to an asynchronous observability engine.
   - **Standalone N+1 Query Burst Detector:** Automatically flags when a client executes the same `SPECTRA_*` statement $\ge N$ times inside a transaction or burst window and recommends batched `= ANY($1)` rewrites.
   - **Idle-in-Transaction Bottleneck Tracker:** Identifies clients holding open transactions idle while waiting on application logic.
   - **Error SQL Reconstruction:** Decodes binary and text `$1..$N` parameters (`UUID`, `INT2/4/8`, `FLOAT4/8`, `TEXT`, `JSONB`, `TIMESTAMPTZ`, `BOOL`) and logs the full reconstructed SQL query whenever PostgreSQL returns an `ErrorResponse ('E')`.
   - **DataRow Payload Bloat Inspector:** Measures wire bytes per column to spot oversized `JSONB`/`TEXT` columns.
   - Built-in real-time HTML dashboard (`http://localhost:6433/`), JSON diagnostics API (`/api/v1/diagnostics`, `/api/v1/pools`), and Prometheus `/metrics`.

4. **Direct-to-Pool PostgREST Automated CRUD & RPC (`:3000`)**
   - Introspects `pg_catalog` (tables, views, columns, primary keys, foreign-key relational graph, enums, and stored procedures) into a lock-free `ArcSwap<CatalogSnapshot>`.
   - Compiles PostgREST HTTP requests (`GET`, `POST` with upsert, `PATCH`, `DELETE`, `POST /rpc/:proc`) into single-query PostgreSQL JSON aggregations (`json_agg` / `row_to_json`) executed directly against `spectrapg-pool` with zero localhost TCP hop.
   - Supports nested foreign-key resource embedding (`?select=id,total_cents,users(id,email),line_items(sku,qty)`), JWT / `x-spectra-*` Row-Level Security (`SET LOCAL role`, `SET LOCAL request.jwt.claims`), and auto-generated OpenAPI 3.1 specs (`GET /openapi.json`).

5. **HA Upstream Router & Zero-Drop Switchover (`spectrapg-ha`)**
   - Replaces HAProxy in front of **Patroni** (Spilo, CrunchyData PGO, Percona), custom HTTP `200`/`503` sidecars (`http_probe`), **CloudNativePG / `repmgr` / `pg_auto_failover` / Stolon** (`sql_probe`), and single-endpoint managed cloud clusters (**AWS Aurora/RDS Multi-AZ, Google Cloud SQL/AlloyDB, Azure Flexible Server**).
   - Holds queued client transactions across planned switchovers without dropping client TCP sockets, evicts stale primary connections, double-verifies `pg_is_in_recovery() == false` & `transaction_read_only == off` (`PG-HA-0004` split-brain guard), transparently re-prepares `SPECTRA_<hash>` statements on the new primary, and automatically rebinds `CatalogCache` `LISTEN/NOTIFY` watchers.
   - Exposes `GET /api/v1/ha`, `POST /api/v1/ha/reprobe`, `SHOW HA` over PGv3 wire, and `spectrapg_ha_*` Prometheus metrics per isolated database slice.

---

## Quick Start (Zero-Config CLI)

```bash
cargo run --release -p spectrapg-server -- \
  --upstream postgresql://postgres:postgres@127.0.0.1:5432/postgres \
  --listen 0.0.0.0:6432 \
  --admin 0.0.0.0:6433 \
  --rest 0.0.0.0:3000
```

Or configure via [`spectra-pg.toml`](spectra-pg.toml) and `SPECTRA_PG__*` environment variables.

---

## Workspace Crates

| Crate | Description |
| :--- | :--- |
| [`spectrapg-diagnostics`](crates/spectrapg-diagnostics/src/lib.rs) | Canonical `PG-*` diagnostic catalog (`PG-CFG-*`, `PG-HA-*`, `PG-ALT-*`, `PG-SEC-*`), envelopes, and `--explain` CLI. |
| [`spectrapg-protocol`](crates/spectrapg-protocol/src/lib.rs) | Zero-copy PGv3 wire framing (`WireFrame`), startup packets, Extended Protocol rewriters, and `$1..$N` binary/text decoders. |
| [`spectrapg-ha`](crates/spectrapg-ha/src/lib.rs) | Per-database isolated HA coordinator, Patroni/HTTP/SQL role probers, split-brain guard, zero-drop switchover gate, and HA Prometheus metrics. |
| [`spectrapg-catalog`](crates/spectrapg-catalog/src/lib.rs) | Live `pg_catalog` introspection, OID dictionary, HA-aware `LISTEN/NOTIFY` watcher, and bidirectional foreign-key relational graph. |
| [`spectrapg-pool`](crates/spectrapg-pool/src/lib.rs) | Smart transaction pooler, `SPECTRA_<hash>` global prepared statement remapper, session state coordinator, and `PgBouncer` admin console. |
| [`spectrapg-observe`](crates/spectrapg-observe/src/lib.rs) | Off-hot-path diagnostics engine (N+1 detector, idle-in-tx tracker, bloat inspector, error reconstructor) & optional Spectra causal correlator. |
| [`spectrapg-rest`](crates/spectrapg-rest/src/lib.rs) | PostgREST-compatible HTTP/JSON CRUD, foreign-key embedding, RPC compiler, and OpenAPI 3.1 generator. |
| [`spectrapg-server`](crates/spectrapg-server/src/lib.rs) | Main binary (`spectrapg`), CLI/TOML configuration, and `:6433` Admin UI & Prometheus server. |

---

## Documentation

- [Architecture Overview](docs/architecture.md)
- [HA Upstream Router & Zero-Drop Switchover](docs/ha-upstream-routing-spec.md)
- [Multi-Database Upstreams & Strict Isolation Strategy](docs/multi-database-isolation.md)
- [PGv3 Wire Protocol & Global Statement Pooling](docs/wire-protocol-and-pooling.md)
- [PostgREST Automated CRUD & RPC Layer](docs/postgrest-crud-api.md)
- [Spectra Ecosystem Progressive Integration (`SpectraGQL` & `SpectraFlux`)](docs/spectra-ecosystem-integration.md)
- [Diagnostic & Error Code Reference](docs/error-codes.md)

---

## License

Dual-licensed under either of:

- [MIT License](LICENSE-MIT)
- [Apache License, Version 2.0](LICENSE-APACHE)

at your option. Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this project shall be dual-licensed as above, without any additional terms or conditions.
