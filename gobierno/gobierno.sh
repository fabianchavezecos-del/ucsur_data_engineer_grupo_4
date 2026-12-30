#!/usr/bin/env bash
# GOBIERNO: identidades y accesos (mínimo privilegio), seguridad a nivel de fila,
# vista autorizada sin PII, descripciones de columnas, linaje y perfilado.
set -u
source "$(dirname "$0")/../00_config.sh"
YO=$(gcloud config get-value account 2>/dev/null)
SA_API="lumina-api-sa@${PROJECT_ID}.iam.gserviceaccount.com"

echo "== 1. Cuenta de servicio de la API (solo lectura de gold) =="
gcloud iam service-accounts create lumina-api-sa --display-name="Lumina API (lectura gold)" 2>/dev/null || echo "(ya existe)"
gcloud projects add-iam-policy-binding "$PROJECT_ID" --member="serviceAccount:$SA_API" \
  --role=roles/bigquery.jobUser --condition=None >/dev/null

echo "== 2. Permisos por capa con SQL DCL (GRANT) y seguridad de fila =="
bq query --use_legacy_sql=false --location="$BQ_LOCATION" <<SQL
-- La API solo lee gold (no bronze ni silver, que tienen datos más sensibles)
GRANT \`roles/bigquery.dataViewer\` ON SCHEMA lumina_gold    TO "serviceAccount:${SA_API}";
GRANT \`roles/bigquery.dataViewer\` ON SCHEMA lumina_gold_rt TO "serviceAccount:${SA_API}";

-- Seguridad a nivel de fila: un gerente regional solo ve su región.
-- (Ejemplo: tú ves todo; la API ve todo; reemplaza el correo del gerente de Brasil.)
CREATE OR REPLACE ROW ACCESS POLICY rap_admin ON lumina_gold.kpi_logistica
  GRANT TO ("user:${YO}", "serviceAccount:${SA_API}") FILTER USING (TRUE);
CREATE OR REPLACE ROW ACCESS POLICY rap_gerente_brasil ON lumina_gold.kpi_logistica
  GRANT TO ("user:gerente.brasil@example.com") FILTER USING (STARTS_WITH(region_logistica, 'R2') OR STARTS_WITH(region_logistica, 'R3') OR STARTS_WITH(region_logistica, 'R4'));
SQL

echo "== 3. Vista autorizada de clientes sin PII para analistas =="
bq query --use_legacy_sql=false --location="$BQ_LOCATION" <<'SQL'
CREATE OR REPLACE VIEW lumina_gold.v_clientes_anonimizados AS
SELECT cliente_key, fuente, pais, region_logistica,
       CASE WHEN edad < 25 THEN '<25' WHEN edad < 40 THEN '25-39' WHEN edad < 60 THEN '40-59'
            WHEN edad IS NULL THEN 'ND' ELSE '60+' END AS rango_edad,
       genero, canal_adquisicion
FROM lumina_silver.clientes;
SQL
# Autorizar la vista sobre el dataset silver (los analistas leen la vista sin acceso a silver)
bq show --format=prettyjson "${PROJECT_ID}:lumina_silver" > /tmp/silver_ds.json
python3 - "$PROJECT_ID" <<'PY'
import json, sys
p = sys.argv[1]
d = json.load(open("/tmp/silver_ds.json"))
v = {"view": {"projectId": p, "datasetId": "lumina_gold", "tableId": "v_clientes_anonimizados"}}
if v not in d.get("access", []):
    d.setdefault("access", []).append(v)
json.dump({"access": d["access"]}, open("/tmp/silver_access.json", "w"))
PY
bq update --source /tmp/silver_access.json "${PROJECT_ID}:lumina_silver" && echo "  vista autorizada OK"

echo "== 4. Diccionario de datos (descripciones de columnas) =="
bq query --use_legacy_sql=false --location="$BQ_LOCATION" <<'SQL'
ALTER TABLE lumina_silver.ventas ALTER COLUMN cliente_key SET OPTIONS(description="Clave conformada: TL-/OL-/UC- + id de origen");
ALTER TABLE lumina_silver.ventas ALTER COLUMN importe_usd SET OPTIONS(description="Importe de la línea en USD (tipo de cambio anual de lumina_silver.tipo_cambio)");
ALTER TABLE lumina_silver.ventas ALTER COLUMN region_logistica SET OPTIONS(description="Una de las 8 regiones logísticas (fn_region_logistica)");
ALTER TABLE lumina_silver.ventas ALTER COLUMN unidad_negocio SET OPTIONS(description="Una de las 12 unidades de negocio (fn_unidad_negocio)");
ALTER TABLE lumina_silver.clientes ALTER COLUMN email_hash SET OPTIONS(description="SHA-256 del email en minúsculas (seudonimización, PII)");
ALTER TABLE lumina_bronze.thelook_users SET OPTIONS(labels=[("pii","si")]);
SQL

echo "== 5. Linaje y catálogo =="
echo "  El linaje de BigQuery queda registrado automáticamente (API datalineage habilitada en 01_setup.sh)."
echo "  Míralo en BigQuery > tabla lumina_gold.cliente_360 > pestaña 'Linaje'."

echo "== 6. (Opcional) Perfilado de datos con Dataplex =="
gcloud dataplex datascans create data-profile perfil-ventas-silver --location="$REGION" \
  --data-source-resource="//bigquery.googleapis.com/projects/${PROJECT_ID}/datasets/lumina_silver/tables/ventas" \
  2>/dev/null && gcloud dataplex datascans run perfil-ventas-silver --location="$REGION" \
  || echo "  (si falla por ubicación, créalo en consola: BigQuery > tabla ventas > pestaña 'Perfil de datos')"

echo "== 7. Calidad de datos =="
bq query --use_legacy_sql=false --location="$BQ_LOCATION" < "$(dirname "$0")/../sql/07_calidad_datos.sql"
echo "Gobierno aplicado."
