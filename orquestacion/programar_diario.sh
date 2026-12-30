#!/usr/bin/env bash
# Orquestación serverless y barata: consulta programada diaria (06:00 Lima = 11:00 UTC)
# que reconstruye silver y gold llamando a los procedimientos almacenados.
set -u
source "$(dirname "$0")/../00_config.sh"
bq mk --transfer_config --location="$BQ_LOCATION" \
  --data_source=scheduled_query \
  --display_name="lumina-refresco-diario" \
  --schedule="every day 11:00" \
  --params='{"query":"CALL lumina_silver.sp_construir_silver(); CALL lumina_gold.sp_construir_gold();"}'
bq ls --transfer_config --transfer_location="$BQ_LOCATION"
