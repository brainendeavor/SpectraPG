# Security Policy

## Supported Versions

Security fixes are applied to the latest `main` branch and the most recent minor release.

| Version | Supported |
| :--- | :--- |
| `0.1.x` / `main` | Yes |

## Reporting a Vulnerability

Please **do not** report security vulnerabilities through public GitHub issues.

Instead, report them privately using one of the following channels:
1. **GitHub Security Advisories:** Use the **Security -> Advisories -> Report a vulnerability** button on the [SpectraPG repository](https://github.com/brainendeavor/SpectraPG/security/advisories).
2. **Direct Contact:** If GitHub Security Advisories are unavailable, contact the maintainer directly via the email address listed on the repository owner's GitHub profile.

Please include:
- A clear description of the vulnerability and affected component (`spectrapg-protocol`, `spectrapg-pool`, `spectrapg-rest`, `spectrapg-catalog`, `spectrapg-observe`, or `spectrapg-server`).
- Steps to reproduce or a minimal proof of concept.
- Potential impact and any suggested remediation.

You can expect an acknowledgment within 72 hours and regular updates as the issue is investigated and patched.

## Deployment Security Recommendations

When deploying `SpectraPG` in production:

1. **Network Isolation & Token Auth on Admin Port (`:6433`):** The built-in Admin UI, diagnostics API, and Prometheus `/metrics` endpoint expose query telemetry and schema metadata. Bind `--admin` to a private interface or restrict access at the network/reverse-proxy layer, and always set `SPECTRA_PG_ADMIN_TOKEN` (which enforces Bearer / `X-Admin-Token` authentication across all `/api/v1/*` telemetry and SQL Runner endpoints). Leave `admin.cors_allowed_origins` empty (same-origin only) unless an explicit external console origin is required.
2. **Production Query Logging & Parameter Redaction Ceiling:** `observability.param_capture_mode` defaults to `"safe"` (preserving non-sensitive scalars while automatically masking passwords, tokens, JWTs, emails, JSONB, and bytea). For strict compliance environments, set `observability.param_capture_mode = "redacted"` (or `"none"`). Always set the boot-time ceiling `SPECTRA_PG__OBSERVABILITY__MAX_PARAM_CAPTURE_MODE=safe` (or `redacted`) in production so the Admin UI/API can never escalate to `"raw"` at runtime. For high-QPS production workloads, set `observability.capture_mode = "slow_and_errors"` (or `"sampled"`) and keep `max_buffer_bytes` and `retention_secs` bounded. If enabling `observability.log_sink.mode = "rotating_file"`, store logs on a restricted volume (`0600` permissions are enforced automatically on Unix) and keep `log_sink.filter = "slow_and_errors"`.
3. **PostgREST JWT Enforcement (`:3000`):** Always configure a strong `jwt_secret` (per-database via `SPECTRA_PG__DATABASES__<NAME>__JWT_SECRET` or `[rest].jwt_secret`) when exposing PostgREST endpoints to untrusted clients. When `jwt_secret` is empty, Bearer token claims are decoded without HMAC verification (intended only for local development or gateway-trusted private networks).
4. **Strict Multi-Database Isolation:** Configure `allowed_users` per database under `[databases.<name>]` to restrict which PostgreSQL startup roles may access each pool.
5. **12-Factor Secret Injection:** Supply upstream PostgreSQL credentials and JWT secrets via environment variables (`DATABASE_URL`, `SPECTRA_PG__UPSTREAM__URL`, `SPECTRA_PG__DATABASES__<NAME>__URL`, `SPECTRA_PG__DATABASES__<NAME>__JWT_SECRET`, `SPECTRA_PG_ADMIN_TOKEN`) or mounted secret files rather than committing credentials into `spectra-pg.toml`.
6. **Disable Unused Surfaces:** Pass `--no-rest` (or set `enable_rest = false` globally or per database) when the PostgREST HTTP interface is not required.
