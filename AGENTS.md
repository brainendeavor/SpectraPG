# AGENTS.md: Developer & Agent Architectural Guide for SpectraPG

This document outlines the core architectural tenets, hot-path performance invariants, multi-database isolation rules, and public-repository standards for engineers and autonomous AI agents working in the `SpectraPG` repository.

---

## 1. Core Architectural Tenets

`SpectraPG` is a standalone-first, single-binary PostgreSQL v3.0 wire transaction pooler, global prepared statement coordinator (`SPECTRA_<hash>`), off-hot-path observability tap, and direct-to-pool PostgREST CRUD/RPC engine built in Rust (Edition 2024).

* **Standalone-First, Zero-Touch Default:** Any PostgreSQL client, ORM, or CLI (`psql`) must be able to point `DATABASE_URL` at `SpectraPG` (`:6432`) as a drop-in `PgBouncer` replacement with zero application code changes, zero SQL comment tags, and zero hard dependency on `SpectraGQL` or `SpectraFlux`.
* **Progressive Ecosystem Integration:** Integration with `SpectraGQL` and `SpectraFlux` (e.g., causal trace correlation via `/api/v1/correlate/operations`) must remain strictly optional and non-intrusive.

---

## 2. Public Open-Source Repository Invariant (Zero Application Pollution)

`SpectraPG` is a public, generic infrastructure appliance and open-source engine.

* **Strict Invariant:** Application-specific domain names, private hostnames, customer database names, proprietary schemas, credentials, tokens, or local machine paths (`file:///Users/...`) must **NEVER** be hardcoded or committed into `SpectraPG` repository files (including `spectra-pg.toml`, `README.md`, `docs/`, `Dockerfile`, or tests).
* **12-Factor Configuration:** All environment-specific upstream URLs, credentials, and JWT secrets must be supplied at runtime via CLI flags, environment variables (`DATABASE_URL`, `SPECTRA_PG__*`), or externally mounted config files.
* **Lean Runtime Containers:** Runtime Docker images must remain lean, run as a non-root user, and never bundle `rustc`, `cargo`, or `git`.

---

## 3. Hot-Path vs. Cold-Path Performance Invariants

* **Zero-Copy PGv3 Framing (`spectrapg-protocol` & `spectrapg-pool`):**
  * Read wire frames as zero-copy `Bytes` slices from `BytesMut`.
  * Inspect only the minimal frame metadata required on the hot path (1-byte tag, 4-byte length, statement/portal names in `'P'`/`'B'`/`'D'`/`'C'`, and 1-byte transaction state `'I'`/`'T'`/`'E'` in `ReadyForQuery ('Z')`).
* **Off-Hot-Path Observability (`spectrapg-observe`):**
  * Never block client wire traffic on parameter decoding, N+1 burst analysis, SQL error reconstruction, or Admin HTTP inspection.
  * Pass `O(1)` reference-counted `Bytes` clones to the asynchronous observability worker.
* **Lock-Free Catalog Reads (`spectrapg-catalog`):**
  * Store introspected `pg_catalog` snapshots in `ArcSwap<CatalogSnapshot>` so PostgREST query compilation never blocks on schema reloads.

---

## 4. Strict Multi-Database Isolation Invariants

When serving multiple PostgreSQL databases from a single `SpectraPG` process, every database must be instantiated as an isolated vertical slice:

* **Zero Shared Mutable State:** Each configured database owns its own `TransactionPool` (physical backends, semaphore, `SPECTRA_*` cache), `CatalogCache` (`LISTEN/NOTIFY` watcher + OID graph), `ObservabilityEngine` (ring buffers, alerts, causal correlation scalars), and `RestConfig` (`jwt_secret`, `anon_role`, `db_schema`, `max_rows`).
* **No Wildcards, No Fallbacks, No Implicit Defaults:**
  * Reject `"*"` and empty database names at configuration load time.
  * Reject unconfigured wire database names with PostgreSQL `FATAL 3D000`.
  * Require explicit database routing on PostgREST (`/db/<name>/...` or `X-Spectra-Database: <name>`) and Admin query-data endpoints (`?db=<name>`).
* **Cryptographic Cancel Keys:** Generate `CancelRequest` secret keys using `ring::rand::SystemRandom` so clients cannot guess or forge cancel tokens across databases or sessions.

---

## 5. Credential & UI Security Invariants

* **Never Leak Secrets in Logs, Errors, or `Debug`:**
  * `PoolConfig::upstream_password` and `RestConfig::jwt_secret` must remain redacted (`[REDACTED]`) in `Debug` output.
  * Error messages parsing database URLs or specs must redact embedded credentials before formatting.
* **Escape Dynamic Content in Admin UI:** All dynamic telemetry fields (SQL strings, `application_name`, database names, recommendations) rendered in the built-in `:6433` Admin Dashboard must be HTML-escaped before DOM insertion.

---

## 6. Development & Verification Conventions

* **Check Workspace:** `cargo check --workspace`
* **Run Unit & Integration Tests:** `cargo test --workspace`
* **Live PostgreSQL 16 Verification:** `./scripts/e2e_live_postgres.sh` (requires Docker and `psql`)

* **Release & Lockfile Hygiene:** Whenever bumping `version` in the root `Cargo.toml`, always run `cargo metadata --format-version 1 > /dev/null` before committing and stage **both** `Cargo.toml` and `Cargo.lock` in the `chore(release)` commit so `--locked` Docker/CI builds never drift.
