#!/usr/bin/env bash
# Ejecuta toda la ruta BATCH en orden (equivalente local del DAG de Airflow).
set -eu
source "$(dirname "$0")/../00_config.sh"
SQL="$(dirname "$0")/../sql"
q() { echo ">> $1"; bq --location="$BQ_LOCATION" query --use_legacy_sql=false --format=pretty < "$SQL/$1"; }
q 02_silver.sql
q 03_gold.sql
q 04_ml.sql
bash "$(dirname "$0")/../gobierno/gobierno.sh"     # reaplica seguridad de fila y corre calidad
bash "$(dirname "$0")/snapshots.sh"
echo "Ruta batch completa."
