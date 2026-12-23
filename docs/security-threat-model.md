# SpectraPG Security Threat Model & Detection Guide

This document details the attack vectors, implemented mitigations, and live detection mechanisms specific to **`SpectraPG`** (PGv3 wire pooler `:6432`, PostgREST CRUD/RPC `:3000`, and Admin API `:6433`). For the cross-ecosystem master threat model, see `SpectraConsole/docs/security-threat-model.md`.

---

## 1. Live Detection Endpoint

* **`GET /api/v1/security/detections`** *(aliased at `/admin/api/v1/security/detections`, requires `SPECTRA_PG_ADMIN_TOKEN`)* — Returns the unified `SecurityDetectionReport` with static posture checks (`PG-POSTURE-01..04`), lock-free `AtomicU64` detector counters, and up to 200 recent security alerts.

---

## 2. SpectraPG Attack Surface Assessment

| Vector | Attack | Overall Threat | Ease | Mitigation Effectiveness | Breach Severity | Detection Feasibility | Live Detector / Endpoint |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **V1** | Direct PGv3 Wire Access (`:6432` Pool-Terminated Trust) | **Critical** *(if exposed)* / **Low** *(private mesh)* | **Trivial** if `:6432` reachable | **Complete** (private mesh only + `[databases.<name>].allowed_users` `FATAL 28000` + strict multi-DB `FATAL 3D000`) | **Catastrophic** | **High** | `wire_auth_rejected`, `wire_unknown_database` |
| **V5** | PostgREST (`:3000`) Expired-Token Replay / Superuser Role Forgery | **Critical** *(if exposed)* / **Low** *(behind GQL)* | **Trivial** if `:3000` reachable | **Complete** (private `:3000` behind `SpectraGQL` + native `exp`/`nbf` ±60s enforcement + denied superuser roles `postgres`, `rds_superuser`, `supabase_admin`) | **Catastrophic** | **Very High** | `rest_expired_jwt_rejected`, `rest_denied_role_attempts` (`CRITICAL`), `rest_direct_bypass` + `PG-POSTURE-04` |
| **V10** | Fail-Open `:6433` Admin API & SQL Runner Abuse | **Critical** *(if exposed unset)* / **Low** *(hardened)* | **Trivial** if exposed unset | **Complete** (bind-aware fail-closed `SPECTRA_PG_ADMIN_TOKEN` + `admin.enable_ui = false` + `allow_write_queries = false`) | **Catastrophic** | **Very High** | `admin_auth_failures`, `admin_quarantine_hits` + `PG-POSTURE-01..03` |

---

## 3. Hardening Checklist for Production
1. **Never** expose `:6432` (PGv3 wire), `:3000` (PostgREST), or `:6433` (Admin API) on the public internet — keep all three strictly on private networking.
2. Configure `[databases.<name>].allowed_users` for every database.
3. Always front `:3000` with `SpectraGQL` (especially in Gateway-Trusted Mode where `jwt_secret = ""`).
4. Set `SPECTRA_PG_ADMIN_TOKEN`, `SPECTRA_PG__ADMIN__ENABLE_UI=false`, and keep `admin.allow_write_queries = false`.
