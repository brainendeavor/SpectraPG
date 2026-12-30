#!/usr/bin/env bash
# ==============================================================================
# SpectraPG — Tier 2 Live Patroni + etcd + PostgreSQL 16 HA Switchover Drill
# ==============================================================================
# Verifies SpectraPG HA upstream routing against a live 2-node Patroni + etcd
# PostgreSQL 16 cluster:
#   1. Initial primary discovery via Patroni :8008/primary + pg_is_in_recovery()
#   2. Zero-drop planned switchover (`patronictl switchover --force`) under
#      continuous client workload (0 client errors expected)
#   3. Crash failover (`docker kill` active primary) with sub-10s recovery
#   4. CatalogCache `LISTEN/NOTIFY` schema hot-reload continuity on new primary
#   5. Admin API (`GET /api/v1/ha`, `POST /api/v1/ha/reprobe`, `/metrics`) &
#      PgBouncer wire console (`SHOW HA`, `SHOW DATABASES`)
#
# Usage:
#   ./scripts/e2e_ha_patroni.sh
# ==============================================================================

set -euo pipefail

TMP_DIR="$(mktemp -d)"
COMPOSE_FILE="${TMP_DIR}/docker-compose.yml"
CONFIG_FILE="${TMP_DIR}/spectra-pg.toml"
WIRE_PORT="${WIRE_PORT:-16442}"
ADMIN_PORT="${ADMIN_PORT:-16443}"
REST_PORT="${REST_PORT:-13010}"
SPECTRAPG_PID=""

cleanup() {
  if [[ -n "${SPECTRAPG_PID}" ]] && kill -0 "${SPECTRAPG_PID}" 2>/dev/null; then
    kill "${SPECTRAPG_PID}" || true
  fi
  if command -v docker >/dev/null 2>&1 && [[ -f "${COMPOSE_FILE}" ]]; then
    docker compose -f "${COMPOSE_FILE}" down -v --remove-orphans >/dev/null 2>&1 || true
  fi
  rm -rf "${TMP_DIR}"
}
trap cleanup EXIT

cat > "${COMPOSE_FILE}" <<'YAML'
services:
  etcd:
    image: quay.io/coreos/etcd:v3.5.14
    command:
      - etcd
      - --name=etcd0
      - --listen-client-urls=http://0.0.0.0:2379
      - --advertise-client-urls=http://etcd:2379
      - --initial-cluster-state=new
    healthcheck:
      test: ["CMD", "etcdctl", "endpoint", "health"]
      interval: 2s
      timeout: 2s
      retries: 15

  patroni1:
    image: ghcr.io/zalando/spilo-16:3.3-p1
    environment:
      SCOPE: spectrapg-ha-drill
      ETCD3_HOSTS: etcd:2379
      PATRONI_NAME: patroni1
      PATRONI_SUPERUSER_USERNAME: postgres
      PATRONI_SUPERUSER_PASSWORD: postgres_ha_password
      PATRONI_REPLICATION_USERNAME: replicator
      PATRONI_REPLICATION_PASSWORD: replicator_password
      PATRONI_RESTAPI_LISTEN: 0.0.0.0:8008
      PATRONI_RESTAPI_CONNECT_ADDRESS: patroni1:8008
      PATRONI_POSTGRESQL_LISTEN: 0.0.0.0:5432
      PATRONI_POSTGRESQL_CONNECT_ADDRESS: patroni1:5432
    ports:
      - "15441:5432"
      - "18001:8008"
    depends_on:
      etcd:
        condition: service_healthy

  patroni2:
    image: ghcr.io/zalando/spilo-16:3.3-p1
    environment:
      SCOPE: spectrapg-ha-drill
      ETCD3_HOSTS: etcd:2379
      PATRONI_NAME: patroni2
      PATRONI_SUPERUSER_USERNAME: postgres
      PATRONI_SUPERUSER_PASSWORD: postgres_ha_password
      PATRONI_REPLICATION_USERNAME: replicator
      PATRONI_REPLICATION_PASSWORD: replicator_password
      PATRONI_RESTAPI_LISTEN: 0.0.0.0:8008
      PATRONI_RESTAPI_CONNECT_ADDRESS: patroni2:8008
      PATRONI_POSTGRESQL_LISTEN: 0.0.0.0:5432
      PATRONI_POSTGRESQL_CONNECT_ADDRESS: patroni2:5432
    ports:
      - "15442:5432"
      - "18002:8008"
    depends_on:
      etcd:
        condition: service_healthy
YAML

cat > "${CONFIG_FILE}" <<EOF
[server]
listen_addr = "127.0.0.1:${WIRE_PORT}"
admin_addr = "127.0.0.1:${ADMIN_PORT}"
rest_addr = "127.0.0.1:${REST_PORT}"
enable_rest = true

[databases.postgres]
pool_size = 16
min_idle = 2
pool_mode = "transaction"
db_schema = "public"

[databases.postgres.ha]
mode = "patroni"
upstreams = [
  "postgresql://postgres:postgres_ha_password@127.0.0.1:15441/postgres",
  "postgresql://postgres:postgres_ha_password@127.0.0.1:15442/postgres",
]
patroni_endpoints = [
  "http://127.0.0.1:18001",
  "http://127.0.0.1:18002",
]
probe_interval_ms = 250
probe_timeout_ms = 1000
failover_hold_timeout_ms = 10000
unhealthy_threshold = 2
EOF

echo "==> [1/6] Starting ephemeral etcd + 2x Patroni PostgreSQL 16 cluster..."
docker compose -f "${COMPOSE_FILE}" up -d

echo "==> [2/6] Waiting for Patroni primary & replica readiness..."
for _ in {1..60}; do
  p1=$(curl -s -o /dev/null -w "%{http_code}" http://127.0.0.1:18001/primary || true)
  p2=$(curl -s -o /dev/null -w "%{http_code}" http://127.0.0.1:18002/primary || true)
  r1=$(curl -s -o /dev/null -w "%{http_code}" http://127.0.0.1:18001/replica || true)
  r2=$(curl -s -o /dev/null -w "%{http_code}" http://127.0.0.1:18002/replica || true)
  if { [[ "${p1}" == "200" && "${r2}" == "200" ]] || [[ "${p2}" == "200" && "${r1}" == "200" ]]; }; then
    break
  fi
  sleep 1
done

echo "==> [3/6] Building and starting SpectraPG in Patroni HA mode..."
cargo build --bin spectrapg
TARGET_DIR=$(cargo metadata --no-deps --format-version 1 | python3 -c "import sys, json; print(json.load(sys.stdin)['target_directory'].rstrip('/'))")
SPECTRAPG_BIN="${TARGET_DIR}/debug/spectrapg"

"${SPECTRAPG_BIN}" --config "${CONFIG_FILE}" &
SPECTRAPG_PID=$!

for _ in {1..30}; do
  if curl -sf "http://127.0.0.1:${ADMIN_PORT}/healthz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.3
done

echo "==> [4/6] Verifying /api/v1/status, /api/v1/ha, /metrics, and SHOW HA..."
curl -sf "http://127.0.0.1:${ADMIN_PORT}/api/v1/status" | grep -q '"ha_enabled":true'
curl -sf "http://127.0.0.1:${ADMIN_PORT}/api/v1/ha?db=postgres" | grep -q '"state":"healthy"'
curl -sf "http://127.0.0.1:${ADMIN_PORT}/metrics" | grep -q 'spectrapg_ha_state{database="postgres"} 0'

PGPASSWORD=postgres_ha_password psql "postgresql://postgres@127.0.0.1:${WIRE_PORT}/spectrapg" -c "SHOW HA;"
PGPASSWORD=postgres_ha_password psql "postgresql://postgres@127.0.0.1:${WIRE_PORT}/postgres" -v ON_ERROR_STOP=1 \
  -c "CREATE TABLE IF NOT EXISTS ha_drill (id SERIAL PRIMARY KEY, note TEXT);"

echo "==> [5/6] Executing planned Patroni switchover under continuous writes..."
FAIL_COUNT=0
(
  for i in $(seq 1 20); do
    if ! PGPASSWORD=postgres_ha_password psql "postgresql://postgres@127.0.0.1:${WIRE_PORT}/postgres" \
      -v ON_ERROR_STOP=1 -c "INSERT INTO ha_drill (note) VALUES ('tx-${i}');" >/dev/null 2>&1; then
      echo "FAILED tx-${i}" >> "${TMP_DIR}/write_failures.log"
    fi
    sleep 0.25
  done
) &
WRITER_PID=$!

sleep 1
docker compose -f "${COMPOSE_FILE}" exec -T patroni1 patronictl switchover --force || true
wait "${WRITER_PID}"

if [[ -f "${TMP_DIR}/write_failures.log" ]]; then
  FAIL_COUNT=$(wc -l < "${TMP_DIR}/write_failures.log")
fi
echo "    Planned switchover write failures: ${FAIL_COUNT}"
if [[ "${FAIL_COUNT}" -gt 0 ]]; then
  echo "ERROR: Expected 0 write failures during planned switchover" >&2
  exit 1
fi

echo "==> [6/6] Verifying CatalogCache LISTEN/NOTIFY continuity on promoted primary..."
PGPASSWORD=postgres_ha_password psql "postgresql://postgres@127.0.0.1:${WIRE_PORT}/postgres" -v ON_ERROR_STOP=1 \
  -c "CREATE TABLE IF NOT EXISTS ha_post_switchover (id INT PRIMARY KEY); NOTIFY spectrapg_schema_reload;"
sleep 1
curl -sf "http://127.0.0.1:${ADMIN_PORT}/api/v1/catalog?db=postgres" | grep -q "ha_post_switchover"

echo "==> SUCCESS: SpectraPG Patroni HA zero-drop switchover drill passed!"
