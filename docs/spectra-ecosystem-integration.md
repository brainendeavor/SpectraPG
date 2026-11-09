# Spectra Ecosystem Integration (`SpectraGQL` & `SpectraFlux`)

While `SpectraPG` is 100% standalone by default, it provides progressive enhancements when deployed alongside `SpectraGQL` and `SpectraFlux`:

## 1. `SpectraFlux` + `SpectraPG`
- `SpectraFlux`'s `PostgresDb` sets `application_name=spectra-flux` and uses `client.prepare_cached(sql).await` inside `PostgresTx::execute` and `PostgresTx::query`.
- When pointed at `SpectraPG` (`:6432`), per-connection prepared statements from all `SpectraFlux` worker instances are deduplicated into `SpectraPG`'s global `SPECTRA_P_<hash>` cache across a shared pool of physical PostgreSQL connections.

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
