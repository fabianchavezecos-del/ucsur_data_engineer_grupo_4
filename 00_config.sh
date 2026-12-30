#!/usr/bin/env bash
# Variables comunes del taller Lumina Retail. Úsalo con:  source 00_config.sh
# Cambia PROJECT_ID si tu lab usa otro proyecto (en capturas anteriores aparecían
# project-78a4f79f-e09c-4db8-b0c y project-a0359fab-8979-4fe6-a0a).
export PROJECT_ID="${PROJECT_ID:-project-78a4f79f-e09c-4db8-b0c}"
export REGION="${REGION:-us-central1}"
export BQ_LOCATION="US"              # thelook_ecommerce está en US: los datasets deben estar en US
export BUCKET="gs://${PROJECT_ID}-lumina-lake"
export TOPIC_EVENTOS="lumina-eventos"
export SUB_EVENTOS="lumina-eventos-sub"
export TOPIC_CYMBAL="cymbal-retail-eventos-app-lab"   # tópico del lab anterior (opcional)

gcloud config set project "$PROJECT_ID" >/dev/null
echo "Proyecto: $PROJECT_ID | Región: $REGION | Bucket: $BUCKET"
