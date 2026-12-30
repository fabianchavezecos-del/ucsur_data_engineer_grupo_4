#!/usr/bin/env bash
# Despliega la API en Cloud Run (escala a cero: no cuesta nada sin tráfico).
set -u
source "$(dirname "$0")/../00_config.sh"
cd "$(dirname "$0")"
gcloud run deploy lumina-api --source . --region "$REGION" \
  --service-account "lumina-api-sa@${PROJECT_ID}.iam.gserviceaccount.com" \
  --set-env-vars "PROJECT_ID=${PROJECT_ID}" \
  --min-instances 0 --max-instances 20 --concurrency 80 --memory 512Mi \
  --allow-unauthenticated      # solo para el taller; en producción: IAM / API Gateway + API keys
URL=$(gcloud run services describe lumina-api --region "$REGION" --format='value(status.url)')
echo "API: $URL   |   Documentación: $URL/docs"
curl -s "$URL/salud"; echo
curl -s "$URL/kpis/ventas?dias=7" | head -c 600; echo
