# Spectra Ecosystem Integration (`SpectraGQL` & `SpectraFlux`)

While `SpectraPG` is 100% standalone by default, it provides progressive enhancements when deployed alongside `SpectraGQL` and `SpectraFlux`:

## 1. `SpectraFlux` + `SpectraPG`
- `SpectraFlux`'s `PostgresDb` sets `application_name=spectra-flux` and uses `client.prepare_cached(sql).await` inside `PostgresTx::execute` and `PostgresTx::query`.
- When pointed at `SpectraPG` (`:6432`), per-connection prepared statements from all `SpectraFlux` worker instances are deduplicated into `SpectraPG`'s global `SPECTRA_<hash>` cache across a shared pool of physical PostgreSQL connections.

## 2. Zero-Touch Causal Value & Foreign-Key Fingerprinting
- `SpectraGQL` or `SpectraFlux` can register active operations via `POST /api/v1/correlate/operations` on `SpectraPG`'s Admin API (`:6433`):
  ```json
  {
    "trace_id": "trace-abc-123",
    "operation_name": "GetOrderDetails",
    "service": "SpectraGQL",
    "scalar_values": ["ord_991"]
  }
  ```
- When `spectrapg-observe` decodes `$1 = "ord_991"` on the PGv3 wire, it correlates the SQL query to `GetOrderDetails` (`trace-abc-123`) automatically—without requiring any SQL comments!
- Furthermore, foreign-key values returned in the first row of `DataRow` (such as `customer_id = "cust_777"`) are chained into the operation's causal value set so downstream queries (`SELECT * FROM customers WHERE id = $1` with `$1 = "cust_777"`) are automatically linked to the same operation trace.

## 3. Authentication, PostgREST RLS & `SpectraGQL` Interop
- **PGv3 Wire (`:6432`):** Uses pool-terminated trust (`AuthenticationOk`) with optional `[databases.<name>].allowed_users` (`FATAL 28000` / `PG-SEC-0001`) and strict multi-database routing (`FATAL 3D000` / `PG-SEC-0002`), while authenticating outbound connections to PostgreSQL via SCRAM-SHA-256 / MD5 / cleartext. Keep `:6432` strictly on private networking.
- **PostgREST (`:3000`) & RLS:** Supports `HS256` JWTs (`[databases.<name>].jwt_secret`), enforces `exp`/`nbf` (±60s, `PG-SEC-0003`), blocks privileged superuser roles (`postgres`, `rds_superuser`, `supabase_admin`, `PG-SEC-0004`), and wraps each query in `BEGIN; SET LOCAL role = '...'; SET LOCAL request.jwt.claims = '...'; <query>; COMMIT;`.
- **Bridging `RS256`/`EdDSA` IdPs (Clerk or `SpectraFlux authn`):** Place `SpectraGQL` in front of private `SpectraPG :3000` in **Gateway-Trusted Mode** (`jwt_secret = ""`) so `SpectraGQL` verifies asymmetric JWKS tokens at the edge and `SpectraPG` propagates the verified JWT payload into PostgreSQL RLS.

## 4. `SpectraConsole` Control-Plane & Security Detections
- `SpectraPG` exposes unauthenticated `GET /api/v1/status` (aliased at `/admin/api/v1/status`) for automatic `SpectraConsole` discovery and authenticated `GET /api/v1/security/detections` (`PG-SEC-0001..0007`) for Security Hub threat monitoring.
- `:6433` enforces **bind-aware fail-closed** authentication via `SPECTRA_PG_ADMIN_TOKEN`. Set `SPECTRA_PG__ADMIN__ENABLE_UI=false` when deploying behind `SpectraConsole`.
- See [SpectraPG Security Threat Model](security-threat-model.md) for the full threat assessment and detection matrix.
