# SpectraPG Architecture

## Design Philosophy: Standalone-First, Zero-Touch by Default

`SpectraPG` is architected so that any developer or DBA can drop it in front of PostgreSQL with the exact same ergonomics as `PgBouncer`—and immediately gain:
1. **Multiplexed Transaction Pooling** with full Extended Query Protocol prepared statement support (`SPECTRA_P_<hash>`).
2. **Wire-Level Observability & Diagnostics** (N+1 burst alerts, idle-in-transaction bottleneck detection, column bloat inspection, and failed query parameter reconstruction) without modifying application code or requiring custom SQL comments.
3. **Optional PostgREST HTTP/JSON CRUD & RPC** compiled directly against the live `pg_catalog` graph and executed in-memory against the transaction pool.

## Data Flow & Hot-Path vs. Cold-Path Separation

1. **Hot Path (`spectrapg-protocol` + `spectrapg-pool`)**:
   - Reads PGv3 frames as zero-copy `Bytes` slices from `BytesMut`.
   - Inspects only the 1-byte tag, 4-byte length, statement/portal names in `'P'`/`'B'`/`'D'`/`'C'`, and the 1-byte transaction state (`'I'`, `'T'`, `'E'`) in `ReadyForQuery ('Z')`.
   - Rewrites client-local prepared statement names to global `SPECTRA_P_<hash>` identifiers so prepared statements are shared across all clients and physical backends.
2. **Cold Path (`spectrapg-observe`)**:
   - Receives `O(1)` reference-counted `Bytes` slices of parameter values and `DataRow` columns.
   - Asynchronously decodes binary/text `$1..$N` parameters, tracks N+1 query bursts, reconstructs SQL on `ErrorResponse ('E')`, and correlates traces.

## Multi-Database Strict Isolation

When serving multiple PostgreSQL databases from a single `SpectraPG` process, every configured database is instantiated as an isolated vertical slice (dedicated `TransactionPool`, `SPECTRA_P_*` cache, `CatalogCache`, `ObservabilityEngine`, and `RestConfig`) with strict exact-match routing and zero wildcard or fallback behavior. See [Multi-Database Upstreams & Strict Isolation Strategy](multi-database-isolation.md) for the full security model and code references.
