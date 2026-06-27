#!/usr/bin/env bash
# Быстрая проверка, что стек живой и данные текут.
# Запуск: bash scripts/smoke_test.sh
set -euo pipefail

CH="http://localhost:8123"
ok()  { printf "  \033[32mOK\033[0m  %s\n" "$1"; }
bad() { printf "  \033[31mFAIL\033[0m %s\n" "$1"; }

echo "== эндпоинты =="
curl -sf "$CH/ping" >/dev/null && ok "ClickHouse :8123" || bad "ClickHouse"
curl -sf "http://localhost:9001" >/dev/null && ok "MinIO console :9001" || bad "MinIO"
curl -sf "http://localhost:8080/health" >/dev/null && ok "Airflow :8080" || bad "Airflow"
curl -sf "http://localhost:9090/-/healthy" >/dev/null && ok "Prometheus :9090" || bad "Prometheus"
curl -sf "http://localhost:9108/metrics" >/dev/null && ok "exporter :9108" || bad "exporter"

echo "== данные в ClickHouse =="
q() { curl -sf "$CH" --data-binary "$1"; }
echo "  raw.raw_orders          : $(q 'SELECT count() FROM raw.raw_orders' || echo '-')"
echo "  raw.raw_couriers        : $(q 'SELECT count() FROM raw.raw_couriers' || echo '-')"
echo "  analytics.fct_orders    : $(q 'SELECT count() FROM analytics.fct_orders' || echo '-')"
echo "  analytics.mart_deficit  : $(q 'SELECT count() FROM analytics.mart_deficit_hourly' || echo '-')"

echo "== топ дефицита (последние часы) =="
q "SELECT darkstore_name, hour, active_orders, available_couriers, deficit
   FROM analytics.mart_deficit_hourly
   ORDER BY hour DESC, deficit DESC LIMIT 10 FORMAT PrettyCompact" || true
