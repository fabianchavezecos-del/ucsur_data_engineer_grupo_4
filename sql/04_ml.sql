-- =====================================================================
-- ML con BigQuery ML
--  A) Vertical 2 "Planes diarios de inventario": pronóstico de demanda (ARIMA_PLUS)
--  B) Segmentación de clientes (K-means sobre RFM) para personalizar la atención
-- =====================================================================

-- A1. Serie diaria de unidades por unidad de negocio (thelook es la fuente con datos vigentes)
CREATE OR REPLACE TABLE lumina_ml.serie_demanda AS
SELECT fecha, unidad_negocio, SUM(unidades) AS unidades
FROM lumina_gold.ventas_diarias
WHERE fuente = 'thelook'
  AND fecha BETWEEN DATE_SUB(CURRENT_DATE(), INTERVAL 730 DAY) AND DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
  AND unidad_negocio != 'Sin clasificar'
GROUP BY 1, 2;

-- A2. Modelo de series de tiempo múltiple (uno por unidad de negocio), con feriados y estacionalidad
CREATE OR REPLACE MODEL lumina_ml.arima_demanda
OPTIONS(
  model_type = 'ARIMA_PLUS',
  time_series_timestamp_col = 'fecha',
  time_series_data_col = 'unidades',
  time_series_id_col = 'unidad_negocio',
  horizon = 30,
  holiday_region = 'US',          -- captura Black Friday / Cyber Monday
  auto_arima = TRUE,
  data_frequency = 'DAILY'
) AS
SELECT * FROM lumina_ml.serie_demanda;

-- A3. Evaluación (AIC, varianza, estacionalidades detectadas)
SELECT * FROM ML.ARIMA_EVALUATE(MODEL lumina_ml.arima_demanda);

-- A4. PLAN DIARIO DE INVENTARIO: pronóstico 30 días + reposición sugerida
CREATE OR REPLACE TABLE lumina_gold.plan_inventario_diario AS
WITH f AS (
  SELECT unidad_negocio, DATE(forecast_timestamp) AS fecha,
         ROUND(forecast_value, 1) AS demanda_esperada,
         ROUND(prediction_interval_upper_bound, 1) AS demanda_alta_p90
  FROM ML.FORECAST(MODEL lumina_ml.arima_demanda, STRUCT(30 AS horizon, 0.9 AS confidence_level))
),
stock AS (
  SELECT unidad_negocio, SUM(unidades_en_stock) AS stock_actual
  FROM lumina_gold.stock_centro GROUP BY 1
)
SELECT f.*, s.stock_actual,
       SUM(f.demanda_alta_p90) OVER (PARTITION BY f.unidad_negocio ORDER BY f.fecha
                                     ROWS BETWEEN CURRENT ROW AND 6 FOLLOWING) AS demanda_7d_p90,
       GREATEST(0, ROUND(SUM(f.demanda_alta_p90) OVER (PARTITION BY f.unidad_negocio ORDER BY f.fecha
                                     ROWS BETWEEN CURRENT ROW AND 6 FOLLOWING) - s.stock_actual)) AS reposicion_sugerida,
       CURRENT_TIMESTAMP() AS generado
FROM f LEFT JOIN stock s USING (unidad_negocio);

-- B1. Segmentación K-means (5 grupos) sobre las 3 fuentes, variables estandarizadas
CREATE OR REPLACE MODEL lumina_ml.kmeans_clientes
OPTIONS(model_type = 'KMEANS', num_clusters = 5, standardize_features = TRUE, kmeans_init_method = 'KMEANS++') AS
SELECT recencia_dias, frecuencia, LN(1 + monto_usd) AS log_monto
FROM lumina_gold.cliente_360;

-- B2. Asignación de segmento a cada cliente
CREATE OR REPLACE TABLE lumina_gold.cliente_segmento_ml AS
SELECT cliente_key, fuente, segmento AS segmento_rfm, CENTROID_ID AS cluster_ml,
       recencia_dias, frecuencia, monto_usd
FROM ML.PREDICT(MODEL lumina_ml.kmeans_clientes,
                (SELECT *, LN(1 + monto_usd) AS log_monto FROM lumina_gold.cliente_360));

-- B3. Perfil de cada cluster (para ponerle nombre de negocio en la presentación)
SELECT cluster_ml, COUNT(*) AS clientes, ROUND(AVG(recencia_dias)) AS recencia_prom,
       ROUND(AVG(frecuencia), 2) AS frecuencia_prom, ROUND(AVG(monto_usd), 2) AS monto_prom,
       STRING_AGG(DISTINCT fuente) AS fuentes
FROM lumina_gold.cliente_segmento_ml GROUP BY 1 ORDER BY monto_prom DESC;
