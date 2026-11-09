# PostgREST Automated CRUD & RPC API (`spectrapg-rest`)

`SpectraPG` includes a built-in PostgREST-compatible HTTP/JSON server (`:3000` by default) that executes directly against `spectrapg-pool` and `spectrapg-catalog` without any extra proxy hop.

## Supported Endpoints & Query Syntax

- **List & Filter (`GET /:table`)**:
  - Column projection & foreign-key embedding:
    ```http
    GET /orders?select=id,total_cents,users(id,email),line_items(sku,qty)&total_cents=gte.5000&order=id.desc&limit=20&offset=0
    ```
  - Filter operators: `eq`, `neq`, `gt`, `gte`, `lt`, `lte`, `like`, `ilike`, `is.null`, `is.true`, `is.false`, `in.(v1,v2)`.
  - Both **Many-to-One** (parent holds FK to target) and **One-to-Many** (target holds FK to parent) relationships are resolved automatically from `spectrapg-catalog`'s foreign-key graph and compiled into a single PostgreSQL `json_agg` / `row_to_json` query.
- **Insert & Upsert (`POST /:table`)**:
  - Accepts a JSON object or array of JSON objects.
  - Pass `Prefer: resolution=merge-duplicates` to compile `ON CONFLICT (<primary_key>) DO UPDATE SET ...`.
- **Update (`PATCH /:table?...`)**:
  - Updates rows matching filter predicates and returns the updated JSON rows.
- **Delete (`DELETE /:table?...`)**:
  - Deletes rows matching filter predicates and returns the deleted JSON rows.
- **Stored Procedures (`POST /rpc/:proc_name`)**:
  - Invokes PostgreSQL functions with named JSON arguments (`arg := val`).
- **OpenAPI 3.1 Schema (`GET /` or `GET /openapi.json`)**:
  - Dynamically generated from the live `CatalogSnapshot`.
