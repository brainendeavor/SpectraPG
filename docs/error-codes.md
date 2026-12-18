---
title: SpectraPG Error Codes (PG-CFG-*)
description: Configuration, admin authentication, multi-database isolation, and PostgREST error code reference for SpectraPG.
service: spectrapg
prefix: PG-CFG
canonical_url: https://fullspectra.io/docs/errors
---

# SpectraPG Error Codes (`PG-CFG-*`)

Every configuration and authentication error in `SpectraPG` carries a unique `PG-CFG-*` error code linking directly to its root cause and remedy (also available online at [fullspectra.io/docs/errors](https://fullspectra.io/docs/errors) and offline inside **SpectraConsole → Reference → Error Codes**).

## Quick-Reference Index

| Code | Title | Stage / HTTP |
| :--- | :--- | :--- |
| [`PG-CFG-0001`](#pg-cfg-0001) | Admin API Token Required or Invalid | HTTP 401 (Admin API) |
| [`PG-CFG-0002`](#pg-cfg-0002) | Invalid or Missing Upstream Database URL | Startup (Pool Init) |
| [`PG-CFG-0003`](#pg-cfg-0003) | Invalid Multi-Database Identifier | Startup (Validation) |
| [`PG-CFG-0004`](#pg-cfg-0004) | Missing Explicit Database Selector | HTTP 400 (Multi-DB API) |
| [`PG-CFG-0005`](#pg-cfg-0005) | Invalid TOML Configuration | Startup (Config Parse) |
| [`PG-CFG-0006`](#pg-cfg-0006) | PostgREST JWT Secret Configuration Error | Startup / REST Auth |
| [`PG-CFG-0007`](#pg-cfg-0007) | SQL Runner Write Queries Disabled | HTTP 403 (SQL Runner) |

---

## `PG-CFG-0001` — Admin API Token Required or Invalid {#pg-cfg-0001}

- **Stage / Status**: `HTTP 401 (Admin API)`
- **Nature**: A request to the `:6433` Admin API (`/api/v1/*`) was rejected because `SPECTRA_PG_ADMIN_TOKEN` is configured on SpectraPG and the caller did not provide a matching Bearer token.
- **Common Causes**:
  1. `SPECTRA_PG_ADMIN_TOKEN` is set on SpectraPG, but not set in SpectraConsole (`SC-CFG-0001`).
  2. Token mismatch between SpectraPG and SpectraConsole (`SC-CFG-0002`).
- **Recommended Remedy**: Set `SPECTRA_PG_ADMIN_TOKEN` to the exact same secret on both SpectraPG and SpectraConsole, then restart SpectraConsole.
- **Verification**: Open **SpectraPG → Pools & Cache** in SpectraConsole and confirm pool metrics load.
- **Related**: `SC-CFG-0001`, `SC-CFG-0002`

---

## `PG-CFG-0002` — Invalid or Missing Upstream Database URL {#pg-cfg-0002}

- **Stage / Status**: `Startup (Pool Init)`
- **Nature**: SpectraPG could not parse or resolve the upstream PostgreSQL connection URL.
- **Common Causes**: Missing `DATABASE_URL`, missing `postgres://` scheme, or unescaped special characters in the password.
- **Recommended Remedy**: Provide a valid `postgres://user:pass@host:5432/dbname` URL via `DATABASE_URL` or `spectra-pg.toml` (URL-encode special characters in passwords).
- **Verification**: Check **SpectraPG → Pools & Cache** for active/idle backend connections.

---

## `PG-CFG-0003` — Invalid Multi-Database Identifier {#pg-cfg-0003}

- **Stage / Status**: `Startup (Validation)`
- **Nature**: A configured database name in `spectra-pg.toml` is empty or uses the forbidden wildcard `"*"`.
- **Common Causes**: Attempting to configure a catch-all wildcard pool.
- **Recommended Remedy**: Configure each PostgreSQL database as an explicit, named slice under `[databases.<name>]`.
- **Verification**: Restart SpectraPG and confirm all expected database names appear in `/api/v1/status`.

---

## `PG-CFG-0004` — Missing Explicit Database Selector {#pg-cfg-0004}

- **Stage / Status**: `HTTP 400 (Multi-DB API)`
- **Nature**: A multi-database SpectraPG instance received an Admin API or PostgREST request without specifying which database slice to target.
- **Common Causes**: Calling `/api/v1/queries` without `?db=<name>` or PostgREST without `/db/<name>/...` or `X-Spectra-Database`.
- **Recommended Remedy**: Supply `?db=<name>` on Admin API calls (SpectraConsole adds this automatically via the database selector).
- **Verification**: Re-issue the request with `?db=<name>` and verify HTTP 200.

---

## `PG-CFG-0005` — Invalid TOML Configuration {#pg-cfg-0005}

- **Stage / Status**: `Startup (Config Parse)`
- **Nature**: `spectra-pg.toml` failed TOML syntax or schema parsing.
- **Common Causes**: Invalid bind address, invalid `max_pool_size`, or syntax errors.
- **Recommended Remedy**: Validate `spectra-pg.toml` against the sample configuration and inspect startup diagnostics.
- **Verification**: Restart SpectraPG and verify `/healthz` returns HTTP 200.

---

## `PG-CFG-0006` — PostgREST JWT Secret Configuration Error {#pg-cfg-0006}

- **Stage / Status**: `Startup / REST Auth`
- **Nature**: The PostgREST engine could not validate JWT tokens because `jwt_secret` is missing or invalid for the target database slice.
- **Common Causes**: Omitting `jwt_secret` under `[databases.<name>.rest]` or `SPECTRA_PG__REST__JWT_SECRET`.
- **Recommended Remedy**: Configure a strong `jwt_secret` and explicit `anon_role` per database slice.
- **Verification**: Send a signed JWT to the PostgREST endpoint and confirm HTTP 200.

---

## `PG-CFG-0007` — SQL Runner Write Queries Disabled {#pg-cfg-0007}

- **Stage / Status**: `HTTP 403 (SQL Runner)`
- **Nature**: A non-read-only SQL query was rejected by the `:6433` Admin SQL Runner.
- **Common Causes**: `admin.allow_write_queries` defaults to `false` for safety.
- **Recommended Remedy**: Keep read-only mode in production, or explicitly enable `admin.allow_write_queries = true` when administrative writes are needed.
- **Verification**: Check the SQL Runner header label to confirm read-only vs. write-capable status.
