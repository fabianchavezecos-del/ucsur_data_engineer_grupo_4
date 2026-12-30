#!/usr/bin/env bash
# =====================================================================
# Taller Lumina Retail: corre TODO de cero en tu propio proyecto de GCP.
#
#   export PROJECT_ID=<tu-proyecto>      # debe tener facturación activa
#   bash correr_todo.sh
#
# Tarda unos 50-60 minutos. Cada paso muestra los minutos transcurridos.
# Al final drena Dataflow (lo único que cobra por hora) y deja la
# evidencia en evidencias/ y evidencias.zip.
# Opcional: SIN_STREAMING=1 bash correr_todo.sh  (salta Dataflow: ~25 min)
# =====================================================================
set -u
cd "$(dirname "$0")"
: "${PROJECT_ID:?Primero corre: export PROJECT_ID=<tu-proyecto>}"
export CLOUDSDK_CORE_DISABLE_PROMPTS=1
source ./00_config.sh
OUT=evidencias; mkdir -p "$OUT"; LOG="$OUT/log.txt"
T0=$(date +%s)
paso() { echo; echo "==== [min $(( ($(date +%s)-T0)/60 ))] $1 ====" | tee -a "$LOG"; }
sqlf() { bq --location="$BQ_LOCATION" query --use_legacy_sql=false --max_rows=30 < "$1" 2>&1 | tee "$OUT/$2.txt"; }
q() { bq --location="$BQ_LOCATION" query --use_legacy_sql=false --format=pretty --max_rows=20 "$2" 2>&1 | tee "$OUT/$1.txt"; }

paso "Facturación"
if [ "$(gcloud billing projects describe "$PROJECT_ID" --format='value(billingEnabled)' 2>/dev/null)" != "True" ]; then
  echo "AVISO: no veo facturación activa en $PROJECT_ID. Actívala en Facturación > Vincular cuenta (Dataflow y Cloud Run la necesitan)."
fi

paso "1 Infraestructura: APIs, bucket, datasets, Pub/Sub, permisos"
bash 01_setup.sh 2>&1 | tee "$OUT/paso_01_setup.txt"
for d in lumina_bronze lumina_bronze_rt lumina_silver lumina_gold lumina_gold_rt lumina_ml; do
  bq --location="$BQ_LOCATION" show --format=none "${PROJECT_ID}:$d" 2>/dev/null \
    || bq --location="$BQ_LOCATION" mk -d "${PROJECT_ID}:$d"
done
bq ls | tee -a "$OUT/paso_01_setup.txt"

paso "2 Ingesta batch: UCI y Olist a Parquet en Cloud Storage"
pip install -q pandas pyarrow openpyxl kagglehub google-cloud-storage 2>&1 | tail -1
python ingesta/descargar_y_subir.py --bucket "$BUCKET" 2>&1 | tee "$OUT/paso_02_ingesta.txt"

paso "2.1 Bronze (Parquet + thelook)"
bash ingesta/cargar_bronze.sh 2>&1 | tee "$OUT/paso_02_1_bronze.txt"

paso "3 Silver: modelo unificado"
sqlf sql/02_silver.sql paso_03_silver

paso "4 Gold: KPIs"
sqlf sql/03_gold.sql paso_04_gold

if [ "${SIN_STREAMING:-0}" != "1" ]; then
  paso "6 Streaming: lanzo Dataflow en segundo plano (mientras entrena ML)"
  nohup bash streaming/lanzar_streaming.sh > "$OUT/paso_06_streaming.txt" 2>&1 &
fi

paso "5 Machine Learning: ARIMA_PLUS + K-means (5-10 min)"
sqlf sql/04_ml.sql paso_05_ml

if [ "${SIN_STREAMING:-0}" != "1" ]; then
  paso "6 Esperando que el job lumina-streaming esté activo"
  for i in $(seq 1 40); do
    J=$(gcloud dataflow jobs list --region="$REGION" --status=active --filter="name=lumina-streaming" --format='value(id)' 2>/dev/null | head -1)
    [ -n "$J" ] && break; sleep 15
  done
  echo "Job: ${J:-no encontrado (revisa $OUT/paso_06_streaming.txt)}"
  sleep 150   # los workers tardan en arrancar
  paso "6.1 Simulador: clics, estantería, GPS y cámaras de frío (6 min)"
  python streaming/simulador_eventos.py --project "$PROJECT_ID" --topic "$TOPIC_EVENTOS" --eps 20 --minutos 6 2>&1 | tail -5 | tee "$OUT/paso_06_1_simulador.txt"
  paso "6.2 Cyber Monday: tráfico x10 (2 min)"
  python streaming/simulador_eventos.py --project "$PROJECT_ID" --topic "$TOPIC_EVENTOS" --eps 20 --minutos 2 --pico 2>&1 | tail -5 | tee "$OUT/paso_06_2_pico.txt"
  sleep 90    # que terminen de escribirse las ventanas
  paso "6.3 Mantenimiento predictivo"
  sqlf sql/06_ml_pdm.sql paso_06_3_pdm
fi

paso "7 Gobierno: cuenta de servicio, permisos por capa, seguridad por fila, calidad"
YO=$(gcloud config get-value account 2>/dev/null)
sed "s/gerente.brasil@example.com/${YO}/" gobierno/gobierno.sh > gobierno/gobierno_run.sh
bash gobierno/gobierno_run.sh 2>&1 | tee "$OUT/paso_07_gobierno.txt"

paso "8 API FastAPI en Cloud Run (~5 min)"
bash api/desplegar_api.sh 2>&1 | tee "$OUT/paso_08_api.txt"
URL=$(gcloud run services describe lumina-api --region "$REGION" --format='value(status.url)' 2>/dev/null)
if [ -n "$URL" ]; then
  { echo "URL: $URL   Docs: $URL/docs"
    for p in /salud "/kpis/ventas?dias=7" /stock/centros /plan-inventario /tiempo-real/metricas /tiempo-real/alertas; do
      echo; echo "GET $p"; curl -s "$URL$p" | head -c 600; echo; done; } | tee "$OUT/paso_08_api_respuestas.txt"
fi

paso "10 Orquestación diaria 06:00 Lima"
bash orquestacion/programar_diario.sh 2>&1 | tee "$OUT/paso_10_orquestacion.txt"

paso "11 Recuperación: snapshots de gold"
bash orquestacion/snapshots.sh 2>&1 | tee "$OUT/paso_11_snapshots.txt"

paso "Consultas de verificación 1 a 10"
q consulta_01_fuentes "SELECT fuente, canal, COUNT(DISTINCT pedido_id) pedidos, ROUND(SUM(importe_usd)) usd FROM lumina_silver.ventas GROUP BY 1,2"
q consulta_02_unidad_fuente "SELECT unidad_negocio, fuente, ROUND(SUM(ingresos_usd)) usd FROM lumina_gold.ventas_diarias GROUP BY 1,2 ORDER BY 1,3 DESC"
q consulta_03_logistica "SELECT fuente, region_logistica, SUM(pedidos) pedidos, ROUND(AVG(dias_entrega_prom),1) dias, ROUND(AVG(pct_a_tiempo),3) a_tiempo, ROUND(AVG(costo_envio_prom_usd),2) flete FROM lumina_gold.kpi_logistica GROUP BY 1,2 ORDER BY 1,2"
q consulta_04_segmentos "SELECT fuente, segmento, COUNT(*) clientes, ROUND(AVG(monto_usd),1) monto FROM lumina_gold.cliente_360 GROUP BY 1,2 ORDER BY 1,3 DESC"
q consulta_05_plan_inventario "SELECT * FROM lumina_gold.plan_inventario_diario WHERE fecha < DATE_ADD(CURRENT_DATE(), INTERVAL 7 DAY) ORDER BY unidad_negocio, fecha"
q consulta_06_tiempo_real "SELECT * FROM lumina_gold_rt.metricas_minuto ORDER BY ventana_inicio DESC LIMIT 20"
q consulta_07_alertas "SELECT tipo_alerta, severidad, COUNT(*) alertas FROM lumina_gold_rt.alertas GROUP BY 1,2 ORDER BY 3 DESC"
q consulta_08_camaras_frio "SELECT * FROM lumina_gold_rt.v_pdm_camaras WHERE estado != 'OK' ORDER BY ts_evento DESC LIMIT 20"
q consulta_09_dead_letter "SELECT * FROM lumina_bronze_rt.eventos_error LIMIT 5"
q consulta_10_calidad "SELECT * FROM lumina_gold.calidad_resultados ORDER BY ts DESC LIMIT 20"

paso "12 Limpieza: drenar Dataflow"
for j in $(gcloud dataflow jobs list --region="$REGION" --status=active --format='value(id)'); do
  gcloud dataflow jobs drain "$j" --region="$REGION"
done
pkill -f pipeline_streaming_lumina.py 2>/dev/null
gcloud dataflow jobs list --region="$REGION" --limit=5 | tee "$OUT/paso_12_dataflow.txt"

rm -f evidencias.zip && zip -qr evidencias.zip "$OUT"
paso "Listo. Descarga la evidencia con: cloudshell download evidencias.zip"
