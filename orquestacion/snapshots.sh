#!/usr/bin/env bash
# PLAN DE RECUPERACIÓN: snapshots diarios de las tablas gold críticas (retención 30 días).
# Complementa el time travel de 7 días y el versionado del bucket.
set -u
source "$(dirname "$0")/../00_config.sh"
HOY=$(date +%Y%m%d)
VENCE=$(date -u -d "+30 days" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -v+30d +%Y-%m-%dT%H:%M:%SZ)
bq --location="$BQ_LOCATION" mk --dataset "${PROJECT_ID}:lumina_backup" 2>/dev/null || true
for t in ventas_diarias kpi_logistica cliente_360 stock_centro plan_inventario_diario; do
  bq --location="$BQ_LOCATION" query --use_legacy_sql=false \
   "CREATE SNAPSHOT TABLE IF NOT EXISTS lumina_backup.${t}_${HOY} CLONE lumina_gold.${t}
    OPTIONS(expiration_timestamp = TIMESTAMP '${VENCE}')" >/dev/null && echo "  snapshot ${t}_${HOY}"
done
# Restaurar ejemplo:  CREATE OR REPLACE TABLE lumina_gold.cliente_360 CLONE lumina_backup.cliente_360_AAAAMMDD;
# Recuperar a un momento anterior (time travel):
#   CREATE OR REPLACE TABLE lumina_gold.cliente_360_rec AS
#   SELECT * FROM lumina_gold.cliente_360 FOR SYSTEM_TIME AS OF TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 HOUR);
# Reprocesar streaming (Pub/Sub guarda 7 días):
#   gcloud pubsub subscriptions seek lumina-eventos-sub --time=2026-12-19T10:00:00Z
