#!/usr/bin/env bash
# Paso 1: APIs, data lake (GCS), datasets BigQuery por capa y Pub/Sub.
set -u
source "$(dirname "$0")/00_config.sh"

echo "== Habilitando APIs =="
gcloud services enable \
  bigquery.googleapis.com bigquerydatatransfer.googleapis.com \
  pubsub.googleapis.com dataflow.googleapis.com storage.googleapis.com \
  run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com \
  datalineage.googleapis.com dataplex.googleapis.com datacatalog.googleapis.com

echo "== Data lake en Cloud Storage (zona raw / staging Dataflow) =="
gsutil mb -l "$BQ_LOCATION" "$BUCKET" 2>/dev/null || echo "(el bucket ya existe)"
# Ciclo de vida: los archivos raw pasan a Nearline a los 30 días (ahorro de costo)
cat > /tmp/lifecycle.json <<'JSON'
{"rule":[{"action":{"type":"SetStorageClass","storageClass":"NEARLINE"},"condition":{"age":30,"matchesPrefix":["raw/"]}}]}
JSON
gsutil lifecycle set /tmp/lifecycle.json "$BUCKET"
gsutil versioning set on "$BUCKET"     # recuperación ante borrados accidentales

echo "== Datasets BigQuery (arquitectura medallion) =="
mk() { bq --location="$BQ_LOCATION" mk --dataset --description "$2" --label capa:"$3" --label dominio:retail "${PROJECT_ID}:$1" 2>/dev/null || echo "(dataset $1 ya existe)"; }
mk lumina_bronze    "Capa bronze: datos crudos tal como llegan (thelook, Olist, UCI)"   bronze
mk lumina_bronze_rt "Capa bronze streaming: eventos crudos de Pub/Sub (IoT, clics, GPS)" bronze
mk lumina_silver    "Capa silver: datos limpios y modelo unificado multi-fuente"          silver
mk lumina_gold      "Capa gold: KPIs y marts para reportes, API y ML"                     gold
mk lumina_gold_rt   "Capa gold tiempo real: agregados por ventana y alertas"              gold
mk lumina_ml        "Modelos BigQuery ML (pronóstico, segmentación, anomalías)"           ml

# Time travel de 7 días (máximo) para poder recuperar tablas: plan de recuperación
for d in lumina_bronze lumina_silver lumina_gold; do
  bq update --max_time_travel_hours=168 "${PROJECT_ID}:$d" >/dev/null
done

echo "== Pub/Sub =="
gcloud pubsub topics create "$TOPIC_EVENTOS" 2>/dev/null || echo "(tópico ya existe)"
gcloud pubsub topics create "${TOPIC_EVENTOS}-dlq" 2>/dev/null || true
gcloud pubsub topics create lumina-alertas 2>/dev/null || true   # alertas que consume la App (push)
gcloud pubsub subscriptions create "$SUB_EVENTOS" --topic="$TOPIC_EVENTOS" \
  --ack-deadline=60 --message-retention-duration=7d \
  --dead-letter-topic="${TOPIC_EVENTOS}-dlq" --max-delivery-attempts=5 2>/dev/null || echo "(suscripción ya existe)"

echo "== Permisos de la cuenta de servicio de Compute (workers de Dataflow) =="
NUM=$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')
SA="${NUM}-compute@developer.gserviceaccount.com"
for r in roles/dataflow.worker roles/bigquery.dataEditor roles/bigquery.jobUser roles/pubsub.subscriber roles/pubsub.viewer roles/pubsub.publisher roles/storage.objectAdmin; do
  gcloud projects add-iam-policy-binding "$PROJECT_ID" --member="serviceAccount:$SA" --role="$r" --condition=None >/dev/null && echo "  $r OK"
done
# Pub/Sub necesita publicar en la DLQ y confirmar en la suscripción
PSA="service-${NUM}@gcp-sa-pubsub.iam.gserviceaccount.com"
gcloud pubsub topics add-iam-policy-binding "${TOPIC_EVENTOS}-dlq" --member="serviceAccount:$PSA" --role=roles/pubsub.publisher >/dev/null
gcloud pubsub subscriptions add-iam-policy-binding "$SUB_EVENTOS" --member="serviceAccount:$PSA" --role=roles/pubsub.subscriber >/dev/null
echo "Setup terminado."
