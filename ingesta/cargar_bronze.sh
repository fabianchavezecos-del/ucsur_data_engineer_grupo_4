#!/usr/bin/env bash
# Carga la zona raw del data lake (Parquet en GCS) a la capa bronze de BigQuery
# y copia thelook_ecommerce (dataset público) a bronze.
set -u
source "$(dirname "$0")/../00_config.sh"

echo "== UCI Online Retail -> lumina_bronze.uci_online_retail =="
# Un solo comodín por URI; en GCS el * también cruza "carpetas". Si cargaste varios días,
# borra las cargas viejas o cambia el comodín por la fecha_carga=AAAA-MM-DD que quieras.
bq --location="$BQ_LOCATION" load --replace --source_format=PARQUET \
  lumina_bronze.uci_online_retail "${BUCKET}/raw/uci_online_retail/*" && echo "  uci OK"

echo "== Olist -> lumina_bronze.olist_* =="
for t in olist_customers olist_orders olist_order_items olist_order_payments olist_order_reviews \
         olist_products olist_sellers olist_geolocation olist_category_translation; do
  bq --location="$BQ_LOCATION" load --replace --source_format=PARQUET \
    "lumina_bronze.$t" "${BUCKET}/raw/olist/$t/*" && echo "  $t OK"
done

echo "== thelook_ecommerce (público) -> lumina_bronze.thelook_* =="
bq --location="$BQ_LOCATION" query --use_legacy_sql=false < "$(dirname "$0")/../sql/01_bronze_thelook.sql"

echo "== Conteo de filas en bronze =="
bq --location="$BQ_LOCATION" query --use_legacy_sql=false --format=pretty \
 "SELECT table_id, row_count, ROUND(size_bytes/1e6,1) AS mb FROM lumina_bronze.__TABLES__ ORDER BY table_id"
