#!/usr/bin/env bash
# Detiene lo que cobra por hora y (opcional) borra todo el taller.
set -u
source "$(dirname "$0")/00_config.sh"
echo "== Drenando jobs de Dataflow activos =="
for j in $(gcloud dataflow jobs list --region="$REGION" --status=active --format='value(id)'); do
  gcloud dataflow jobs drain "$j" --region="$REGION"
done
read -p "¿Borrar también datasets, bucket, tópicos y la API? (escribe SI): " r
[ "$r" = "SI" ] || exit 0
for d in lumina_bronze lumina_bronze_rt lumina_silver lumina_gold lumina_gold_rt lumina_ml lumina_backup; do
  bq rm -r -f -d "${PROJECT_ID}:$d"
done
gcloud run services delete lumina-api --region="$REGION" --quiet
gcloud pubsub subscriptions delete "$SUB_EVENTOS" --quiet
gcloud pubsub topics delete "$TOPIC_EVENTOS" "${TOPIC_EVENTOS}-dlq" lumina-alertas --quiet
gsutil -m rm -r "$BUCKET"
