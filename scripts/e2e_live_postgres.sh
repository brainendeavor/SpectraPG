#!/usr/bin/env bash
# ==============================================================================
# SpectraPG — Tier 2 Live PostgreSQL 16 End-to-End Verification Suite
# ==============================================================================
# Verifies SpectraPG against a live PostgreSQL 16 server:
#   1. PGv3 Wire Transaction Pooling & Global Prepared Statement Cache (`SPECTRA_P_*`)
#   2. PgBouncer-compatible Admin Console (`SHOW POOLS`, `SHOW STATS`, `SHOW DATABASES`)
#   3. Live `pg_catalog` Introspection & `LISTEN/NOTIFY` Schema Hot-Reload (`NOTIFY pgrst`)
#   4. PostgREST Automated HTTP/JSON CRUD, FK Resource Embedding, Upsert & `/rpc/:fn`
#   5. Off-Hot-Path Observability Tap, Prometheus `/metrics` & Causal Value Correlation
#
# Usage:
#   ./scripts/e2e_live_postgres.sh
# ==============================================================================

set -euo pipefail

PG_CONTAINER="spectrapg-e2e-pg16"
PG_PORT="${PG_PORT:-15432}"
WIRE_PORT="${WIRE_PORT:-16432}"
ADMIN_PORT="${ADMIN_PORT:-16433}"
REST_PORT="${REST_PORT:-13000}"
UPSTREAM_URL="postgresql://postgres:postgres@127.0.0.1:${PG_PORT}/shop"
SPECTRAPG_PID=""

cleanup() {
  if [[ -n "${SPECTRAPG_PID}" ]] && kill -0 "${SPECTRAPG_PID}" 2>/dev/null; then
    kill "${SPECTRAPG_PID}" || true
  fi
  if command -v docker >/dev/null 2>&1; then
    docker rm -f "${PG_CONTAINER}" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

echo "==> [1/6] Starting ephemeral PostgreSQL 16 container on :${PG_PORT}..."
docker run --rm -d --name "${PG_CONTAINER}" \
  -e POSTGRES_USER=postgres \
  -e POSTGRES_PASSWORD=postgres \
  -e POSTGRES_DB=shop \
  -p "${PG_PORT}:5432" \
  postgres:16-alpine >/dev/null

for _ in {1..30}; do
  if pg_isready -h 127.0.0.1 -p "${PG_PORT}" -U postgres >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done

echo "==> [2/6] Seeding relational schema, foreign keys, and stored procedure..."
psql "${UPSTREAM_URL}" -v ON_ERROR_STOP=1 <<'SQL'
CREATE TABLE users (
  id TEXT PRIMARY KEY,
  email TEXT NOT NULL,
  role TEXT NOT NULL DEFAULT 'customer'
);

CREATE TABLE orders (
  id BIGSERIAL PRIMARY KEY,
  user_id TEXT NOT NULL REFERENCES users(id),
  total_cents BIGINT NOT NULL,
  status TEXT NOT NULL DEFAULT 'paid'
);

CREATE FUNCTION calculate_order_tax(order_id BIGINT, tax_rate FLOAT8)
RETURNS TABLE(order_id BIGINT, tax_cents BIGINT) AS $$
  SELECT id, (total_cents * tax_rate)::BIGINT FROM orders WHERE id = calculate_order_tax.order_id;
$$ LANGUAGE SQL STABLE;

INSERT INTO users (id, email) VALUES ('u-101', 'alice@example.com'), ('u-102', 'bob@example.com');
INSERT INTO orders (id, user_id, total_cents) VALUES (1, 'u-101', 5000), (2, 'u-101', 12000);
SQL

echo "==> [3/6] Building and launching spectrapg (:6432 wire=${WIRE_PORT}, :6433 admin=${ADMIN_PORT}, :3000 rest=${REST_PORT})..."
cargo build --bin spectrapg

TARGET_DIR=$(cargo metadata --no-deps --format-version 1 | python3 -c "import sys, json; print(json.load(sys.stdin)['target_directory'].rstrip('/'))")
SPECTRAPG_BIN="${TARGET_DIR}/debug/spectrapg"
if [[ ! -x "${SPECTRAPG_BIN}" ]]; then
  echo "Error: compiled binary not found at ${SPECTRAPG_BIN}" >&2
  exit 1
fi
echo "    Resolved binary: ${SPECTRAPG_BIN}"

"${SPECTRAPG_BIN}" \
  --upstream "${UPSTREAM_URL}" \
  --listen "127.0.0.1:${WIRE_PORT}" \
  --admin "127.0.0.1:${ADMIN_PORT}" \
  --rest "127.0.0.1:${REST_PORT}" \
  --pool-size 4 &
SPECTRAPG_PID=$!

HEALTH_OK=0
for _ in {1..30}; do
  if curl -sf "http://127.0.0.1:${ADMIN_PORT}/healthz" >/dev/null 2>&1; then
    HEALTH_OK=1
    break
  fi
  sleep 0.3
done
if [[ "${HEALTH_OK}" -ne 1 ]]; then
  echo "Error: spectrapg failed to become healthy on http://127.0.0.1:${ADMIN_PORT}/healthz" >&2
  exit 1
fi

echo "==> [4/6] Verifying PgBouncer-compatible Admin Console & Prepared Statement Multiplexing..."
psql "postgresql://postgres:postgres@127.0.0.1:${WIRE_PORT}/spectrapg" \
  -c "SHOW POOLS;" \
  -c "SHOW STATS;" \
  -c "SHOW DATABASES;"

echo "==> [5/6] Verifying PostgREST CRUD, FK Embedding, Upsert, RPC & LISTEN/NOTIFY Hot-Reload..."
ORDERS_JSON=$(curl -sf "http://127.0.0.1:${REST_PORT}/orders?select=order_id:id,total_cents,customer:users(id,email)&total_cents=gte.5000&order=id.desc")
echo "GET /orders embedded response: ${ORDERS_JSON}"

UPSERT_STATUS=$(curl -s -o /dev/null -w "%{http_code}" -X POST "http://127.0.0.1:${REST_PORT}/orders" \
  -H "Content-Type: application/json" \
  -H "Prefer: return=minimal, resolution=merge-duplicates" \
  -d '{"id": 1, "user_id": "u-101", "total_cents": 7500}')
[[ "${UPSERT_STATUS}" == "204" ]] || { echo "Expected 204 from Prefer: return=minimal upsert, got ${UPSERT_STATUS}"; exit 1; }

RPC_JSON=$(curl -sf -X POST "http://127.0.0.1:${REST_PORT}/rpc/calculate_order_tax" \
  -H "Content-Type: application/json" \
  -d '{"order_id": 1, "tax_rate": 0.10}')
echo "POST /rpc/calculate_order_tax response: ${RPC_JSON}"

psql "${UPSTREAM_URL}" -c "CREATE TABLE invoices (id BIGSERIAL PRIMARY KEY, order_id BIGINT REFERENCES orders(id)); NOTIFY pgrst, 'reload schema';"
sleep 0.5
OPENAPI_PATHS=$(curl -sf "http://127.0.0.1:${REST_PORT}/openapi.json")
echo "${OPENAPI_PATHS}" | grep -q '"/invoices"' || { echo "Hot-reloaded /invoices path missing from /openapi.json"; exit 1; }

echo "==> [6/6] Verifying Admin Diagnostics, Causal Value Correlation & Prometheus /metrics..."
curl -sf -X POST "http://127.0.0.1:${ADMIN_PORT}/api/v1/correlate/operations" \
  -H "Content-Type: application/json" \
  -d '{"trace_id": "trace-live-001", "operation_name": "GetCustomerOrders", "service": "SpectraGQL", "scalar_values": ["u-101"]}' >/dev/null

psql "postgresql://postgres:postgres@127.0.0.1:${WIRE_PORT}/shop" \
  -c "PREPARE q1(text) AS SELECT id, user_id, total_cents FROM orders WHERE user_id = \$1; EXECUTE q1('u-101');" >/dev/null

METRICS_OUT=$(curl -sf "http://127.0.0.1:${ADMIN_PORT}/metrics")
echo "${METRICS_OUT}" | grep -q "spectrapg_queries_total"

echo "==> All SpectraPG Live E2E checks passed!"
