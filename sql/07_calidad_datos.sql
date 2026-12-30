-- =====================================================================
-- GOBIERNO: CALIDAD DE DATOS. Registra cada control en una tabla histórica
-- y al final falla (ASSERT) si un control crítico no pasa.
-- =====================================================================
CREATE TABLE IF NOT EXISTS lumina_gold.calidad_resultados (
  ts TIMESTAMP, capa STRING, tabla STRING, control STRING, valor FLOAT64, umbral FLOAT64, ok BOOL, critico BOOL
);

INSERT INTO lumina_gold.calidad_resultados
WITH c AS (
  SELECT 'silver' capa, 'ventas' tabla, 'filas_por_fuente_min' control,
         CAST((SELECT MIN(n) FROM (SELECT COUNT(*) n FROM lumina_silver.ventas GROUP BY fuente)) AS FLOAT64) valor,
         1000.0 umbral, TRUE critico, '>=' op
  UNION ALL SELECT 'silver','ventas','fuentes_presentes',
         CAST((SELECT COUNT(DISTINCT fuente) FROM lumina_silver.ventas) AS FLOAT64), 3, TRUE, '>='
  UNION ALL SELECT 'silver','ventas','linea_id_duplicados',
         CAST((SELECT COUNT(*) - COUNT(DISTINCT linea_id) FROM lumina_silver.ventas) AS FLOAT64), 0, TRUE, '<='
  UNION ALL SELECT 'silver','ventas','pct_importe_nulo',
         (SELECT COUNTIF(importe_usd IS NULL) / COUNT(*) FROM lumina_silver.ventas), 0.001, TRUE, '<='
  UNION ALL SELECT 'silver','ventas','pct_cliente_nulo_thelook_olist',
         (SELECT COUNTIF(cliente_key IS NULL) / COUNT(*) FROM lumina_silver.ventas WHERE fuente != 'uci'), 0.0, TRUE, '<='
  UNION ALL SELECT 'silver','ventas','pct_entrega_antes_de_pedido',
         (SELECT COUNTIF(fecha_entrega < fecha_pedido) / COUNT(*) FROM lumina_silver.ventas), 0.001, FALSE, '<='
  UNION ALL SELECT 'silver','productos','pct_sin_unidad_negocio',
         (SELECT COUNTIF(unidad_negocio = 'Sin clasificar') / COUNT(*) FROM lumina_silver.productos), 0.35, FALSE, '<='
  UNION ALL SELECT 'silver','ventas','integridad_producto_pct',
         (SELECT COUNTIF(p.producto_key IS NULL) / COUNT(*) FROM lumina_silver.ventas v
          LEFT JOIN lumina_silver.productos p USING (producto_key)), 0.0, TRUE, '<='
  UNION ALL SELECT 'gold','ventas_diarias','frescura_thelook_dias',
         CAST((SELECT DATE_DIFF(CURRENT_DATE(), MAX(fecha), DAY) FROM lumina_gold.ventas_diarias WHERE fuente='thelook') AS FLOAT64), 2, FALSE, '<='
)
SELECT CURRENT_TIMESTAMP(), capa, tabla, control, valor, umbral,
       IF(op = '>=', valor >= umbral, valor <= umbral) AS ok, critico
FROM c;

SELECT * FROM lumina_gold.calidad_resultados
WHERE ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 5 MINUTE) ORDER BY ok, critico DESC;

ASSERT NOT EXISTS (
  SELECT 1 FROM lumina_gold.calidad_resultados
  WHERE ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 5 MINUTE) AND critico AND NOT ok
) AS 'Falló un control crítico de calidad: revisa lumina_gold.calidad_resultados';
