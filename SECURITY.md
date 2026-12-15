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

1. **Network Isolation of Admin Port (`:6433`):** The built-in Admin UI, diagnostics API, and Prometheus `/metrics` endpoint expose query telemetry and schema metadata. Bind `--admin` to a private interface or restrict access at the network/reverse-proxy layer; do not expose `:6433` directly to the public internet.
2. **PostgREST JWT Enforcement (`:3000`):** Always configure a strong `jwt_secret` (per-database via `SPECTRA_PG__DATABASES__<NAME>__JWT_SECRET` or `[rest].jwt_secret`) when exposing PostgREST endpoints to untrusted clients. When `jwt_secret` is empty, Bearer token claims are decoded without HMAC verification (intended only for local development or gateway-trusted private networks).
3. **Strict Multi-Database Isolation:** Configure `allowed_users` per database under `[databases.<name>]` to restrict which PostgreSQL startup roles may access each pool.
4. **12-Factor Secret Injection:** Supply upstream PostgreSQL credentials and JWT secrets via environment variables (`DATABASE_URL`, `SPECTRA_PG__UPSTREAM__URL`, `SPECTRA_PG__DATABASES__<NAME>__URL`, `SPECTRA_PG__DATABASES__<NAME>__JWT_SECRET`) or mounted secret files rather than committing credentials into `spectra-pg.toml`.
5. **Disable Unused Surfaces:** Pass `--no-rest` (or set `enable_rest = false` globally or per database) when the PostgREST HTTP interface is not required.
