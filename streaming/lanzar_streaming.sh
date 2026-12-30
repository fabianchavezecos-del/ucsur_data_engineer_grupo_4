#!/usr/bin/env bash
# Crea las tablas de tiempo real, lanza el job de Dataflow y arranca el simulador.
set -u
source "$(dirname "$0")/../00_config.sh"
cd "$(dirname "$0")"
pip install -q "apache-beam[gcp]" google-cloud-pubsub
bq --location="$BQ_LOCATION" query --use_legacy_sql=false < ../sql/05_streaming_tablas.sql

python pipeline_streaming_lumina.py --project="$PROJECT_ID" --region="$REGION" \
  --runner=DataflowRunner --temp_location="$BUCKET/temp" --staging_location="$BUCKET/staging" \
  --job_name=lumina-streaming --streaming --enable_streaming_engine \
  --max_num_workers=5 --autoscaling_algorithm=THROUGHPUT_BASED \
  --subscription="$SUB_EVENTOS" --alert_topic=lumina-alertas

echo "Job enviado. Espera ~3 min a que esté 'Running' en Dataflow > Jobs y luego:"
echo "  python simulador_eventos.py --project $PROJECT_ID --topic $TOPIC_EVENTOS --eps 20 --minutos 10"
echo "  python simulador_eventos.py --project $PROJECT_ID --topic $TOPIC_EVENTOS --eps 20 --minutos 3 --pico   # Cyber Monday"
