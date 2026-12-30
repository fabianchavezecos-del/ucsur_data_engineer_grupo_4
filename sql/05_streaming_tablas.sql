-- =====================================================================
-- Tablas de la ruta de TIEMPO REAL (vertical 1) y MANTENIMIENTO PREDICTIVO (vertical 4)
-- Crear ANTES de lanzar el pipeline de streaming.
-- =====================================================================
CREATE TABLE IF NOT EXISTS lumina_bronze_rt.eventos (
  event_id STRING, tipo STRING, ts_evento TIMESTAMP, ts_ingesta TIMESTAMP NOT NULL,
  tienda_id STRING, region_logistica STRING, cliente_key STRING, producto_key STRING,
  dispositivo_id STRING, accion STRING, valor FLOAT64, payload STRING
)
PARTITION BY DATE(ts_ingesta)
CLUSTER BY tipo, tienda_id
OPTIONS(description="Eventos crudos de Pub/Sub: click, stock_estante, gps_repartidor, telemetria_frio",
        partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS lumina_bronze_rt.eventos_error (
  ts_ingesta TIMESTAMP, error STRING, mensaje STRING
) PARTITION BY DATE(ts_ingesta);

CREATE TABLE IF NOT EXISTS lumina_gold_rt.metricas_minuto (
  ventana_inicio TIMESTAMP, ventana_fin TIMESTAMP, region_logistica STRING, tipo STRING,
  eventos INT64, compras INT64, ingresos_usd FLOAT64, valor_promedio FLOAT64
) PARTITION BY DATE(ventana_inicio) CLUSTER BY region_logistica;

CREATE TABLE IF NOT EXISTS lumina_gold_rt.alertas (
  ts TIMESTAMP, tipo_alerta STRING, severidad STRING, tienda_id STRING, dispositivo_id STRING,
  producto_key STRING, valor FLOAT64, umbral FLOAT64, mensaje STRING
) PARTITION BY DATE(ts);

-- ---------- Vistas de consumo ----------
-- Stock en estantería más reciente por tienda y producto (lo que consulta la App)
CREATE OR REPLACE VIEW lumina_gold_rt.v_stock_estante_actual AS
SELECT tienda_id, producto_key, region_logistica, valor AS unidades, ts_evento
FROM lumina_bronze_rt.eventos
WHERE tipo = 'stock_estante' AND ts_ingesta >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
QUALIFY ROW_NUMBER() OVER (PARTITION BY tienda_id, producto_key ORDER BY ts_evento DESC) = 1;

-- Cruce streaming x batch: stock en tienda enriquecido con el catálogo unificado (silver)
CREATE OR REPLACE VIEW lumina_gold_rt.v_stock_estante_enriquecido AS
SELECT s.*, p.nombre, p.unidad_negocio, p.precio_lista_usd
FROM lumina_gold_rt.v_stock_estante_actual s
LEFT JOIN lumina_silver.productos p USING (producto_key);

-- Última posición de cada repartidor
CREATE OR REPLACE VIEW lumina_gold_rt.v_repartidores AS
SELECT dispositivo_id AS repartidor_id, region_logistica,
       CAST(JSON_VALUE(payload, '$.lat') AS FLOAT64) AS lat,
       CAST(JSON_VALUE(payload, '$.lon') AS FLOAT64) AS lon,
       JSON_VALUE(payload, '$.pedido_id') AS pedido_id, valor AS velocidad_kmh, ts_evento
FROM lumina_bronze_rt.eventos
WHERE tipo = 'gps_repartidor' AND ts_ingesta >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
QUALIFY ROW_NUMBER() OVER (PARTITION BY dispositivo_id ORDER BY ts_evento DESC) = 1;

-- MANTENIMIENTO PREDICTIVO: z-score móvil de temperatura por cámara frigorífica
CREATE OR REPLACE VIEW lumina_gold_rt.v_pdm_camaras AS
WITH t AS (
  SELECT dispositivo_id, tienda_id, ts_evento, valor AS temperatura_c,
         CAST(JSON_VALUE(payload, '$.consumo_kw') AS FLOAT64) AS consumo_kw,
         AVG(valor) OVER w AS media_movil, STDDEV(valor) OVER w AS desv_movil
  FROM lumina_bronze_rt.eventos
  WHERE tipo = 'telemetria_frio' AND ts_ingesta >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
  WINDOW w AS (PARTITION BY dispositivo_id ORDER BY UNIX_SECONDS(ts_evento) RANGE BETWEEN 1800 PRECEDING AND 1 PRECEDING)
)
SELECT *, SAFE_DIVIDE(temperatura_c - media_movil, desv_movil) AS z_score,
       CASE WHEN temperatura_c > 8 THEN 'CRITICA: cadena de frío rota'
            WHEN ABS(SAFE_DIVIDE(temperatura_c - media_movil, desv_movil)) > 3 THEN 'ANOMALIA: revisar compresor'
            ELSE 'OK' END AS estado
FROM t;
