-- =====================================================================
-- MANTENIMIENTO PREDICTIVO con BigQuery ML (correr cuando haya >= 30 min de telemetría)
-- K-means entrenado con telemetría "normal" y ML.DETECT_ANOMALIES sobre lo nuevo.
-- =====================================================================
CREATE OR REPLACE MODEL lumina_ml.kmeans_pdm_frio
OPTIONS(model_type='KMEANS', num_clusters=4, standardize_features=TRUE) AS
SELECT valor AS temperatura_c,
       CAST(JSON_VALUE(payload, '$.consumo_kw') AS FLOAT64) AS consumo_kw,
       CAST(JSON_VALUE(payload, '$.vibracion_mm_s') AS FLOAT64) AS vibracion_mm_s,
       IF(JSON_VALUE(payload, '$.puerta_abierta') = 'true', 1, 0) AS puerta_abierta
FROM lumina_bronze_rt.eventos
WHERE tipo = 'telemetria_frio' AND ts_ingesta >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY);

CREATE OR REPLACE TABLE lumina_gold_rt.pdm_anomalias AS
SELECT dispositivo_id, tienda_id, ts_evento, temperatura_c, consumo_kw, vibracion_mm_s,
       is_anomaly, normalized_distance
FROM ML.DETECT_ANOMALIES(
  MODEL lumina_ml.kmeans_pdm_frio, STRUCT(0.02 AS contamination),
  (SELECT dispositivo_id, tienda_id, ts_evento, valor AS temperatura_c,
          CAST(JSON_VALUE(payload, '$.consumo_kw') AS FLOAT64) AS consumo_kw,
          CAST(JSON_VALUE(payload, '$.vibracion_mm_s') AS FLOAT64) AS vibracion_mm_s,
          IF(JSON_VALUE(payload, '$.puerta_abierta') = 'true', 1, 0) AS puerta_abierta
   FROM lumina_bronze_rt.eventos
   WHERE tipo = 'telemetria_frio' AND ts_ingesta >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)));

SELECT dispositivo_id, COUNTIF(is_anomaly) AS anomalias, COUNT(*) AS lecturas,
       ROUND(MAX(temperatura_c), 1) AS temp_max
FROM lumina_gold_rt.pdm_anomalias GROUP BY 1 ORDER BY anomalias DESC;
