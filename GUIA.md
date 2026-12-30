# Taller de Arquitectura Big Data: Lumina Retail (RetailSmart) en Google Cloud

Implementación completa del back-end de datos que pide el taller, construida sobre lo que ya
vimos en el curso: Pub/Sub, Dataflow (Apache Beam), BigQuery con capas medallion
bronze/silver/gold, y el pipeline `cymbal-retail-eventos-app-lab → procesol.Clientes`.

## 1. Qué pide el taller y dónde está cada cosa

| Pide el taller | Dónde se resuelve |
|---|---|
| Conectar fuentes distintas (thelook, Olist, UCI) y cruzarlas | `sql/02_silver.sql`: modelo unificado con claves `TL-`/`OL-`/`UC-`, monedas en USD, 12 unidades de negocio, 8 regiones logísticas |
| **Ingesta**: streaming de clics y batch de inventarios | Batch: `ingesta/` (GCS en Parquet → bronze). Streaming: `streaming/simulador_eventos.py` → Pub/Sub |
| **Procesamiento**: tiempo real y por lotes | Tiempo real: `streaming/pipeline_streaming_lumina.py` (Beam, ventanas de 1 min, alertas). Lotes: procedimientos SQL silver/gold |
| **Almacenamiento** según volumen y velocidad | GCS (lago, Parquet, ciclo de vida), BigQuery particionado y clusterizado, Pub/Sub (7 días de retención) |
| Vertical 1: decisiones en tiempo real | `lumina_gold_rt.metricas_minuto`, `alertas`, `v_stock_estante_actual`, `v_repartidores` + tópico `lumina-alertas` |
| Vertical 2: planes diarios de inventario | `sql/04_ml.sql`: ARIMA_PLUS con feriados → `lumina_gold.plan_inventario_diario` |
| Vertical 3: informes operativos (OLAP) | `lumina_gold.ventas_diarias`, `kpi_logistica`, `embudo_conversion`, `cliente_360`, `estacionalidad` |
| Vertical 4: mantenimiento predictivo | `v_pdm_camaras` (z-score) y `sql/06_ml_pdm.sql` (K-means + `ML.DETECT_ANOMALIES`) |
| **Gobierno** | `gobierno/gobierno.sh` + `sql/07_calidad_datos.sql` |
| **Presentación / visualización** | Looker Studio (sección 9) + API `api/` (FastAPI en Cloud Run) |
| Interoperabilidad (APIs para la App) | `api/main.py`, documentación OpenAPI automática en `/docs` |
| Plan de recuperación | Sección 10 + `orquestacion/snapshots.sh` |
| Presentación con diagramas y justificación | Deck de diapositivas (enlace en el hilo) |

## 2. Arquitectura

```
FUENTES                      INGESTA                 PROCESAMIENTO                 ALMACENAMIENTO / SERVICIO
───────                      ───────                 ─────────────                 ─────────────────────────
Apps (clics App/web) ─┐
IoT estantes / GPS   ─┼─► Pub/Sub lumina-eventos ─► Dataflow (Beam) streaming ─► bronze_rt.eventos
IoT cámaras de frío  ─┘     (+ DLQ, 7 días)          ventanas 1 min, reglas    ─► gold_rt.metricas_minuto
Tiendas (Cymbal)     ───► Pub/Sub cymbal-... ───► Dataflow ─► procesol.Clientes ─► gold_rt.alertas ─► Pub/Sub lumina-alertas ─► App
                                                                                          │
ERP / e-commerce (thelook) ─► BigQuery (copia) ─┐                                        ▼
Marketplace (Olist CSV) ─────► GCS raw Parquet ─┼─► bronze ─► silver (modelo unificado) ─► gold (KPIs) ─► Looker Studio
Tienda/mayorista (UCI XLSX) ─► GCS raw Parquet ─┘                                          │            ─► API Cloud Run ─► App
                                                                                           └► BigQuery ML (pronóstico, segmentos, PdM)
GOBIERNO transversal: IAM mínimo privilegio · seguridad de fila · vista autorizada sin PII · email con hash ·
calidad de datos (ASSERT) · linaje automático · etiquetas y diccionario · time travel + snapshots
```

## 3. Antes de empezar

1. Abre **Cloud Shell** (recomendado para los `.sh`) o una **Terminal de JupyterLab**.
2. Sube la carpeta `taller-lumina-retail` completa (en Cloud Shell: menú ⋮ → *Upload* → carpeta;
   en JupyterLab: arrástrala al panel izquierdo).
3. Revisa el proyecto en `00_config.sh`. Viene `project-78a4f79f-e09c-4db8-b0c`; en una captura
   anterior también aparecía `project-a0359fab-8979-4fe6-a0a`. Usa el del lab activo:
   ```bash
   cd taller-lumina-retail
   export PROJECT_ID=<tu-proyecto>    # opcional, si no es el que viene por defecto
   source 00_config.sh
   ```

> Si en el editor de BigQuery de Cloud Shell sale *"No database source selected"*, ejecuta los
> `.sql` con los scripts (`bq query < archivo.sql`) o pégalos en la consola de BigQuery con tu
> proyecto seleccionado. Todos los SQL usan `dataset.tabla` sin proyecto, así que corren en el
> proyecto activo.

## 4. Paso a paso

### Paso 1. Infraestructura (≈2 min)
```bash
bash 01_setup.sh
```
Crea el bucket del lago (`gs://$PROJECT_ID-lumina-lake`, con versionado y ciclo de vida), los
datasets `lumina_bronze`, `lumina_bronze_rt`, `lumina_silver`, `lumina_gold`, `lumina_gold_rt` y
`lumina_ml` (todos en US, porque thelook está en US), los tópicos `lumina-eventos`,
`lumina-eventos-dlq` y `lumina-alertas`, la suscripción con dead-letter, y los permisos de los workers.

### Paso 2. Ingesta batch (≈5 min)
```bash
pip install -q pandas pyarrow openpyxl kagglehub google-cloud-storage
python ingesta/descargar_y_subir.py --bucket $BUCKET
bash ingesta/cargar_bronze.sh
```
* UCI Online Retail se descarga solo desde archive.ics.uci.edu.
* Olist se baja con `kagglehub`. Si te pide credenciales, descarga el zip desde
  https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce, súbelo y descomprímelo en
  `datos/olist/`, y corre `python ingesta/descargar_y_subir.py --bucket $BUCKET --solo olist --olist_dir datos/olist`.
* `cargar_bronze.sh` carga los Parquet a `lumina_bronze` y copia las 7 tablas de thelook.
  Al final muestra el conteo de filas por tabla.

### Paso 3. Silver: modelo unificado (≈1 min)
```bash
bq query --use_legacy_sql=false < sql/02_silver.sql
```
Crea las funciones `fn_unidad_negocio`, `fn_region_logistica`, `fn_pais` y `fn_estado`, la tabla
`tipo_cambio`, y el procedimiento `sp_construir_silver()`, que genera `clientes`, `productos`,
`ventas`, `eventos_web` e `inventario`. Termina con un resumen por fuente (líneas, pedidos,
ingresos y rango de fechas).

### Paso 4. Gold: KPIs (≈1 min)
```bash
bq query --use_legacy_sql=false < sql/03_gold.sql
```

### Paso 5. Machine Learning (≈5–10 min por el entrenamiento)
```bash
bq query --use_legacy_sql=false < sql/04_ml.sql
```

### Paso 6. Tiempo real (≈5 min para que arranque el job)
```bash
bash streaming/lanzar_streaming.sh
# cuando el job diga Running en Dataflow > Jobs:
python streaming/simulador_eventos.py --project $PROJECT_ID --topic lumina-eventos --eps 20 --minutos 10
```
Para probar escalabilidad (**Cyber Monday**) corre el simulador con `--pico` (10 veces más tráfico)
y mira en Dataflow cómo el autoescalado sube los workers (máximo 5 en el taller).
Con 30 minutos o más de telemetría puedes entrenar el modelo de mantenimiento predictivo:
```bash
bq query --use_legacy_sql=false < sql/06_ml_pdm.sql
```
Opcional, para integrar el lab anterior como 4.ª fuente (tiendas físicas):
`bq query --use_legacy_sql=false < sql/08_integracion_cymbal.sql`

### Paso 7. Gobierno y calidad
Antes, abre `gobierno/gobierno.sh` y cambia `gerente.brasil@example.com` por un correo real o
bórralo de la política.
```bash
bash gobierno/gobierno.sh
```
> Importante: cuando se reconstruye `kpi_logistica` se pierden sus políticas de fila. Por eso
> `orquestacion/run_batch.sh` vuelve a correr el gobierno al final.

### Paso 8. API para la App (≈3 min)
```bash
bash api/desplegar_api.sh
```
Abre `<URL>/docs` para probar los endpoints: `/kpis/ventas`, `/clientes/{cliente_key}`
(por ejemplo `TL-123`), `/stock/centros`, `/stock/tienda/T01`, `/plan-inventario`,
`/tiempo-real/metricas` y `/tiempo-real/alertas`.

### Paso 9. Orquestación
```bash
bash orquestacion/programar_diario.sh   # consulta programada diaria 06:00 Lima (serverless)
# o todo de una vez, a mano:
bash orquestacion/run_batch.sh
```
`orquestacion/dag_lumina.py` es la versión en Apache Airflow (Cloud Composer) para la presentación.
En el taller no se despliega porque Composer cuesta unos USD 300 al mes o más.

## 5. Consultas para verificar (y para las capturas)

```sql
-- Las 3 fuentes cruzadas en un mismo modelo
SELECT fuente, canal, COUNT(DISTINCT pedido_id) pedidos, ROUND(SUM(importe_usd)) usd
FROM lumina_silver.ventas GROUP BY 1,2;

-- Unidad de negocio x fuente (rompe los silos)
SELECT unidad_negocio, fuente, ROUND(SUM(ingresos_usd)) usd
FROM lumina_gold.ventas_diarias GROUP BY 1,2 ORDER BY 1,3 DESC;

-- Logística: días de entrega, puntualidad y costo de envío (Olist trae flete y fecha estimada)
SELECT fuente, region_logistica, SUM(pedidos) pedidos, ROUND(AVG(dias_entrega_prom),1) dias,
       ROUND(AVG(pct_a_tiempo),3) a_tiempo, ROUND(AVG(costo_envio_prom_usd),2) flete
FROM lumina_gold.kpi_logistica GROUP BY 1,2 ORDER BY 1,2;

-- Segmentos de clientes
SELECT fuente, segmento, COUNT(*) clientes, ROUND(AVG(monto_usd),1) monto
FROM lumina_gold.cliente_360 GROUP BY 1,2 ORDER BY 1,3 DESC;

-- Plan de inventario de la próxima semana
SELECT * FROM lumina_gold.plan_inventario_diario
WHERE fecha < DATE_ADD(CURRENT_DATE(), INTERVAL 7 DAY) ORDER BY unidad_negocio, fecha;

-- Tiempo real (con el simulador corriendo)
SELECT * FROM lumina_gold_rt.metricas_minuto ORDER BY ventana_inicio DESC LIMIT 20;
SELECT tipo_alerta, severidad, COUNT(*) FROM lumina_gold_rt.alertas GROUP BY 1,2;
SELECT * FROM lumina_gold_rt.v_pdm_camaras WHERE estado != 'OK' ORDER BY ts_evento DESC LIMIT 20;
SELECT * FROM lumina_bronze_rt.eventos_error LIMIT 5;   -- dead-letter funcionando
```

## 6. Visualización (Looker Studio)

1. Entra a https://lookerstudio.google.com → *Crear* → *Fuente de datos* → **BigQuery** → tu proyecto.
2. Agrega como fuentes: `lumina_gold.v_ventas_bi`, `lumina_gold.kpi_logistica`,
   `lumina_gold.embudo_conversion`, `lumina_gold.plan_inventario_diario`,
   `lumina_gold_rt.metricas_minuto` y `lumina_gold_rt.alertas`.
3. Arma 4 páginas:
   * **Ejecutivo**: tarjetas de ingresos, pedidos y ticket; serie diaria; barras por unidad de
     negocio; mapa por país; filtros de fuente, canal y región.
   * **Logística**: días de entrega y % a tiempo por región; costo de envío como % del ingreso.
   * **Clientes y conversión**: embudo (sesiones → producto → carrito → compra) por canal; segmentos RFM.
   * **Operación en tiempo real**: eventos y compras por minuto, tabla de alertas, y la frecuencia
     de actualización de datos en 1 minuto (*Archivo → Configuración del informe*).

Alternativa de código abierto: Apache Superset con el conector `sqlalchemy-bigquery`. Sirve para
justificar la regla de código abierto, aunque en el taller basta con Looker Studio, que es gratis.

## 7. Justificación del código abierto

La regla del taller es "uso obligatorio de código abierto". La propuesta usa GCP como servicio
administrado, pero el código y los formatos son abiertos, así que se puede migrar sin reescribirlo:

| Capa | Lo que usamos | Base abierta y alternativa portable |
|---|---|---|
| Mensajería | Pub/Sub | API compatible con Kafka; en otra nube o en local: Apache Kafka |
| Procesamiento | Dataflow | **Apache Beam**: el mismo código corre en Flink o Spark |
| Lago | GCS + **Parquet** | Formato abierto; se puede pasar a Apache Iceberg (BigLake) |
| Orquestación | Consultas programadas / Composer | **Apache Airflow** (el DAG incluido) |
| API | Cloud Run | **FastAPI + Uvicorn** en un contenedor Docker estándar (corre en Kubernetes) |
| BI | Looker Studio | **Apache Superset** |
| Data warehouse | BigQuery | SQL estándar; alternativas: Trino, ClickHouse, DuckDB |

## 8. Criterios de evaluación

* **Escalabilidad (Cyber Monday)**: Pub/Sub absorbe picos sin aprovisionar nada, Dataflow escala
  workers por throughput, BigQuery es serverless, Cloud Run llega a 20 instancias y la API tiene
  caché. La prueba es `simulador_eventos.py --pico`.
* **Fiabilidad (cae el inventario de una tienda clave)**: los sensores publican en Pub/Sub, que
  guarda 7 días; cuando el sistema vuelve se reprocesa con `seek`. La App sigue respondiendo con el
  último stock conocido (`v_stock_estante_actual`) y con el stock del centro de distribución más
  cercano (`stock_centro`). Los mensajes corruptos van a la DLQ en vez de tumbar el job.
* **Interoperabilidad**: API REST con OpenAPI, eventos de alerta *push* en `lumina-alertas`,
  claves conformadas entre fuentes y formato Parquet.
* **Costos**: todo es serverless y escala a cero, salvo los workers de Dataflow. La sección 9 trae
  la estimación.

## 9. Costo aproximado del taller

Precios de lista aproximados en US, a verificar en https://cloud.google.com/products/calculator:

| Servicio | Uso en el taller | Costo aprox. |
|---|---|---|
| BigQuery almacenamiento | ~2–3 GB | < USD 0,10 al mes (10 GB gratis) |
| BigQuery consultas | ~20–50 GB procesados | USD 0 (1 TB al mes gratis) |
| BigQuery ML | ARIMA y K-means sobre datos pequeños | USD 0 a 1 |
| Dataflow streaming | 1–2 workers durante 1 hora | USD 0,2 a 0,6 por hora |
| Pub/Sub | < 1 GB | USD 0 (10 GB al mes gratis) |
| Cloud Run | escala a cero | USD 0 (capa gratuita) |

**Lo único que cobra mientras está encendido es el job de Dataflow.** Al terminar, corre
`bash 99_limpieza.sh` (hace *drain* del job y opcionalmente borra todo).

## 10. Plan de recuperación (RPO/RTO)

| Falla | Mecanismo | RPO | RTO |
|---|---|---|---|
| Se cae el pipeline de streaming | Pub/Sub retiene 7 días; se relanza el job y se usa `seek` | 0 | < 15 min |
| Mensajes corruptos | DLQ (`lumina-eventos-dlq` y `bronze_rt.eventos_error`) | 0 | n/a |
| Borrado o error en una tabla | Time travel de 7 días (`FOR SYSTEM_TIME AS OF`) + snapshots diarios de 30 días | < 24 h | < 30 min |
| Se borra un archivo del lago | Versionado del bucket | 0 | minutos |
| Cae una región de GCP | Datasets y bucket multi-región US | ≈0 | automático |
| Cae el sistema de inventario de una tienda | Buffer local en el gateway IoT, último stock conocido y stock del centro de distribución | minutos | degradación controlada |

## 11. Notas y supuestos

* Las tres fuentes cubren periodos distintos: UCI 2010–2011, Olist 2016–2018 y thelook de 2019
  hasta hoy. Por eso la recencia RFM se mide contra la última fecha de cada fuente y la
  estacionalidad se compara por mes del año.
* Los tipos de cambio son promedios anuales aproximados (`lumina_silver.tipo_cambio`).
* La unidad de negocio sale de palabras clave en la categoría o descripción. En UCI, que no tiene
  categoría, es aproximada. El control de calidad `pct_sin_unidad_negocio` mide cuántas quedan sin clasificar.
* Los timestamps de Olist están en hora de Brasil pero se guardan como UTC. Para el taller es
  aceptable; en producción se convertirían con la zona `America/Sao_Paulo`.
* Nada de esto se ejecutó en tu proyecto de GCP. Probé localmente el pipeline de Beam, el
  simulador y la API, y revisé la sintaxis de los SQL. Si algún paso da error en BigQuery,
  pégame el mensaje.
