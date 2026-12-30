#!/usr/bin/env bash
# =====================================================================
# Completa los pasos pendientes del taller Lumina Retail (Entrega 3) y
# guarda la evidencia de las consultas 5 a 10 en evidencias/.
#
# Uso (en Cloud Shell, dentro de la carpeta taller-lumina-retail):
#   bash completar_pendientes.sh
# Al final: cloudshell download evidencias.zip   (y súbelo al chat)
#
# Pasos que corre: 6.3 mantenimiento predictivo, 6.4 integración (si existe
# procesol.Clientes), 8 API en Cloud Run, 10 orquestación diaria,
# 11 snapshots, consultas 5-10 y 12 drenar Dataflow (deja de cobrar).
# No borra datos: el borrado total sigue siendo opcional con 99_limpieza.sh.
# =====================================================================
set -u
cd "$(dirname "$0")"
export PROJECT_ID="${PROJECT_ID:-project-5ba7d6e7-08dc-40f8-935}"
export CLOUDSDK_CORE_DISABLE_PROMPTS=1
source ./00_config.sh

OUT=evidencias
mkdir -p "$OUT"
LOG="$OUT/log.txt"
: > "$LOG"
paso() { echo; echo "==== $1 ====" | tee -a "$LOG"; }
q() {  # q <nombre> <sql>  -> guarda CSV y tabla legible
  bq --location="$BQ_LOCATION" query --use_legacy_sql=false --format=csv --max_rows=50 "$2" > "$OUT/$1.csv" 2>>"$LOG" \
    && bq --location="$BQ_LOCATION" query --use_legacy_sql=false --format=pretty --max_rows=20 "$2" | tee "$OUT/$1.txt" \
    || echo "  (falló $1, ver $LOG)" | tee -a "$LOG"
}

paso "Telemetría disponible para mantenimiento predictivo"
q telemetria_disponible "SELECT tipo, COUNT(*) eventos, MIN(ts_ingesta) desde, MAX(ts_ingesta) hasta FROM lumina_bronze_rt.eventos GROUP BY 1 ORDER BY 1"

paso "6.3 Mantenimiento predictivo (K-means + DETECT_ANOMALIES)"
N=$(bq --location="$BQ_LOCATION" query --use_legacy_sql=false --format=csv \
  "SELECT COUNT(*) FROM lumina_bronze_rt.eventos WHERE tipo='telemetria_frio' AND ts_ingesta >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)" 2>>"$LOG" | tail -1)
echo "Lecturas de cámaras de frío en las últimas 24 h: ${N:-0}" | tee -a "$LOG"
if [ "${N:-0}" -lt 50 ] 2>/dev/null; then
  echo "Hay pocos datos de las últimas 24 h. Si el job de Dataflow sigue activo, corre antes:" | tee -a "$LOG"
  echo "  python streaming/simulador_eventos.py --project \$PROJECT_ID --topic lumina-eventos --eps 20 --minutos 10" | tee -a "$LOG"
  echo "Si ya no está activo: bash streaming/lanzar_streaming.sh, luego el simulador, y vuelve a correr este script." | tee -a "$LOG"
  # Entrena igual con los últimos 7 días si hay algo
  sed 's/INTERVAL 1 DAY/INTERVAL 7 DAY/' sql/06_ml_pdm.sql > /tmp/06_ml_pdm_7d.sql
  bq --location="$BQ_LOCATION" query --use_legacy_sql=false < /tmp/06_ml_pdm_7d.sql | tee "$OUT/paso_6_3_pdm.txt"
else
  bq --location="$BQ_LOCATION" query --use_legacy_sql=false < sql/06_ml_pdm.sql | tee "$OUT/paso_6_3_pdm.txt"
fi

paso "6.4 Integración con el lab anterior (procesol.Clientes)"
if bq show --format=none "${PROJECT_ID}:procesol.Clientes" 2>/dev/null; then
  bq --location="$BQ_LOCATION" query --use_legacy_sql=false < sql/08_integracion_cymbal.sql | tee "$OUT/paso_6_4_omnicanal.txt"
else
  echo "No existe procesol.Clientes en este proyecto: se omite (paso opcional)." | tee -a "$LOG" "$OUT/paso_6_4_omnicanal.txt"
fi

paso "8 API FastAPI en Cloud Run"
bash api/desplegar_api.sh 2>&1 | tee "$OUT/paso_8_api.txt"
URL=$(gcloud run services describe lumina-api --region "$REGION" --format='value(status.url)' 2>/dev/null)
if [ -n "$URL" ]; then
  { echo "URL: $URL"; echo "Docs: $URL/docs"
    for p in /salud "/kpis/ventas?dias=7" /stock/centros "/plan-inventario" /tiempo-real/metricas /tiempo-real/alertas; do
      echo; echo "GET $p"; curl -s "$URL$p" | head -c 800; echo
    done; } | tee "$OUT/paso_8_api_respuestas.txt"
fi

paso "10 Orquestación: refresco diario 06:00 Lima"
bash orquestacion/programar_diario.sh 2>&1 | tee "$OUT/paso_10_orquestacion.txt"

paso "11 Recuperación: snapshots de gold (30 días)"
bash orquestacion/snapshots.sh 2>&1 | tee "$OUT/paso_11_snapshots.txt"
bq ls "${PROJECT_ID}:lumina_backup" | tee -a "$OUT/paso_11_snapshots.txt"

paso "Consultas de verificación 5 a 10"
q consulta_05_plan_inventario "SELECT * FROM lumina_gold.plan_inventario_diario WHERE fecha < DATE_ADD(CURRENT_DATE(), INTERVAL 7 DAY) ORDER BY unidad_negocio, fecha"
q consulta_06_tiempo_real "SELECT * FROM lumina_gold_rt.metricas_minuto ORDER BY ventana_inicio DESC LIMIT 20"
q consulta_07_alertas "SELECT tipo_alerta, severidad, COUNT(*) alertas FROM lumina_gold_rt.alertas GROUP BY 1,2 ORDER BY 3 DESC"
q consulta_08_camaras_frio "SELECT * FROM lumina_gold_rt.v_pdm_camaras WHERE estado != 'OK' ORDER BY ts_evento DESC LIMIT 20"
q consulta_09_dead_letter "SELECT * FROM lumina_bronze_rt.eventos_error LIMIT 5"
q consulta_10_calidad "SELECT * FROM lumina_gold.calidad_resultados ORDER BY ts DESC LIMIT 20"
q extra_fechas_futuras "SELECT fuente, COUNTIF(DATE(fecha_pedido) > CURRENT_DATE()) futuras, COUNT(*) lineas FROM lumina_silver.ventas GROUP BY 1"
q extra_segmentos_ml "SELECT * FROM lumina_gold.cliente_segmento_ml LIMIT 20"

paso "12 Limpieza: drenar Dataflow (lo único que cobra por hora)"
for j in $(gcloud dataflow jobs list --region="$REGION" --status=active --format='value(id)'); do
  gcloud dataflow jobs drain "$j" --region="$REGION" | tee -a "$LOG"
done
gcloud dataflow jobs list --region="$REGION" --limit=5 | tee "$OUT/paso_12_dataflow.txt"

rm -f evidencias.zip && zip -qr evidencias.zip "$OUT"
echo
echo "Listo. Descarga la evidencia con:  cloudshell download evidencias.zip"
echo "Súbela al chat y la agrego a la página web del proyecto."
