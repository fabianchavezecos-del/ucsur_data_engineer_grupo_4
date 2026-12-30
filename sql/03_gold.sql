-- =====================================================================
-- GOLD: marts de negocio para Informes Operativos (OLAP), API y ML
-- =====================================================================
CREATE OR REPLACE PROCEDURE lumina_gold.sp_construir_gold()
BEGIN

  -- 1. VENTAS DIARIAS por fuente/canal/región/unidad de negocio  (vertical 3: informes operativos)
  CREATE OR REPLACE TABLE lumina_gold.ventas_diarias
  PARTITION BY DATE_TRUNC(fecha, MONTH)
  CLUSTER BY region_logistica, unidad_negocio AS
  SELECT DATE(fecha_pedido) AS fecha, fuente, canal, region_logistica, unidad_negocio,
         COUNT(DISTINCT pedido_id) AS pedidos,
         SUM(cantidad) AS unidades,
         ROUND(SUM(importe_usd), 2) AS ingresos_usd,
         ROUND(SAFE_DIVIDE(SUM(importe_usd), COUNT(DISTINCT pedido_id)), 2) AS ticket_promedio_usd,
         COUNT(DISTINCT cliente_key) AS clientes
  FROM lumina_silver.ventas
  WHERE estado NOT IN ('cancelado', 'devuelto')
  GROUP BY 1, 2, 3, 4, 5;

  -- 2. LOGÍSTICA Y COSTO POR PEDIDO (mensual): tiempos de entrega, puntualidad, flete
  CREATE OR REPLACE TABLE lumina_gold.kpi_logistica AS
  WITH pedidos AS (
    SELECT pedido_id, fuente, region_logistica,
           DATE_TRUNC(DATE(MIN(fecha_pedido)), MONTH) AS mes,
           SUM(importe_usd) AS importe_usd, SUM(flete_usd) AS flete_usd,
           MAX(dias_entrega) AS dias_entrega,
           LOGICAL_AND(entregado_a_tiempo) AS a_tiempo,
           ANY_VALUE(estado) AS estado
    FROM lumina_silver.ventas
    GROUP BY pedido_id, fuente, region_logistica
  )
  SELECT mes, fuente, region_logistica,
         COUNT(*) AS pedidos,
         COUNTIF(estado = 'entregado') AS pedidos_entregados,
         COUNTIF(estado = 'cancelado') AS pedidos_cancelados,
         ROUND(AVG(dias_entrega), 2) AS dias_entrega_prom,
         APPROX_QUANTILES(dias_entrega, 100)[OFFSET(90)] AS dias_entrega_p90,
         ROUND(SAFE_DIVIDE(COUNTIF(a_tiempo), COUNTIF(a_tiempo IS NOT NULL)), 4) AS pct_a_tiempo,
         ROUND(AVG(flete_usd), 2) AS costo_envio_prom_usd,
         ROUND(SAFE_DIVIDE(SUM(flete_usd), SUM(IF(flete_usd IS NOT NULL, importe_usd, NULL))), 4) AS costo_envio_pct_ingreso,
         ROUND(AVG(importe_usd), 2) AS ticket_prom_usd
  FROM pedidos
  GROUP BY 1, 2, 3;

  -- 3. EMBUDO DE CONVERSIÓN diario por canal de tráfico (clics -> compra)
  CREATE OR REPLACE TABLE lumina_gold.embudo_conversion
  PARTITION BY fecha AS
  WITH s AS (
    SELECT DATE(MIN(fecha_evento)) AS fecha, sesion_id, ANY_VALUE(canal_trafico) AS canal_trafico,
           LOGICAL_OR(tipo_evento = 'product') AS vio_producto,
           LOGICAL_OR(tipo_evento = 'cart') AS agrego_carrito,
           LOGICAL_OR(tipo_evento = 'purchase') AS compro
    FROM lumina_silver.eventos_web
    GROUP BY sesion_id
  )
  SELECT fecha, canal_trafico,
         COUNT(*) AS sesiones, COUNTIF(vio_producto) AS sesiones_producto,
         COUNTIF(agrego_carrito) AS sesiones_carrito, COUNTIF(compro) AS sesiones_compra,
         ROUND(SAFE_DIVIDE(COUNTIF(compro), COUNT(*)), 4) AS tasa_conversion,
         ROUND(SAFE_DIVIDE(COUNTIF(agrego_carrito AND NOT compro), COUNTIF(agrego_carrito)), 4) AS tasa_abandono_carrito
  FROM s GROUP BY 1, 2;

  -- 4. CLIENTE 360 + RFM (cruza las 3 fuentes en un mismo modelo)
  CREATE OR REPLACE TABLE lumina_gold.cliente_360
  CLUSTER BY fuente, segmento AS
  WITH ref AS (   -- cada fuente cubre un periodo distinto: la recencia se mide contra su última fecha
    SELECT fuente, MAX(fecha_pedido) AS fecha_ref FROM lumina_silver.ventas GROUP BY fuente
  ),
  base AS (
    SELECT v.cliente_key, v.fuente,
           MIN(v.fecha_pedido) AS primera_compra, MAX(v.fecha_pedido) AS ultima_compra,
           TIMESTAMP_DIFF(ANY_VALUE(r.fecha_ref), MAX(v.fecha_pedido), DAY) AS recencia_dias,
           COUNT(DISTINCT v.pedido_id) AS frecuencia,
           ROUND(SUM(v.importe_usd), 2) AS monto_usd,
           APPROX_TOP_COUNT(v.unidad_negocio, 1)[OFFSET(0)].value AS unidad_favorita,
           APPROX_TOP_COUNT(v.canal, 1)[OFFSET(0)].value AS canal
    FROM lumina_silver.ventas v JOIN ref r USING (fuente)
    WHERE v.cliente_key IS NOT NULL AND v.estado NOT IN ('cancelado','devuelto')
    GROUP BY v.cliente_key, v.fuente
  ),
  rfm AS (
    SELECT *,
           6 - NTILE(5) OVER (PARTITION BY fuente ORDER BY recencia_dias) AS r_score,
           NTILE(5) OVER (PARTITION BY fuente ORDER BY frecuencia) AS f_score,
           NTILE(5) OVER (PARTITION BY fuente ORDER BY monto_usd) AS m_score
    FROM base
  )
  SELECT rfm.*, c.pais, c.region_logistica, c.edad, c.genero,
         CASE
           WHEN r_score >= 4 AND f_score >= 4 AND m_score >= 4 THEN 'Campeones'
           WHEN r_score >= 3 AND f_score >= 3 THEN 'Leales'
           WHEN r_score >= 4 AND f_score <= 2 THEN 'Nuevos / prometedores'
           WHEN r_score <= 2 AND f_score >= 3 THEN 'En riesgo'
           WHEN r_score <= 2 AND f_score <= 2 THEN 'Perdidos'
           ELSE 'Necesitan atención'
         END AS segmento
  FROM rfm LEFT JOIN lumina_silver.clientes c USING (cliente_key);

  -- 5. STOCK Y COBERTURA por centro de distribución  (vertical 2: insumo del plan de inventario)
  CREATE OR REPLACE TABLE lumina_gold.stock_centro AS
  SELECT centro_distribucion, unidad_negocio, ANY_VALUE(latitude) AS latitud, ANY_VALUE(longitude) AS longitud,
         COUNTIF(en_stock) AS unidades_en_stock,
         ROUND(SUM(IF(en_stock, costo_usd, 0)), 2) AS valor_stock_usd,
         ROUND(AVG(IF(en_stock, dias_en_stock, NULL)), 1) AS dias_prom_en_stock,
         COUNTIF(fecha_venta >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)) AS vendidas_30d,
         ROUND(SAFE_DIVIDE(COUNTIF(en_stock),
               COUNTIF(fecha_venta >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)) / 30), 1) AS cobertura_dias
  FROM lumina_silver.inventario
  GROUP BY 1, 2;

  -- 6. ESTACIONALIDAD comparada entre fuentes (índice mensual por unidad de negocio)
  CREATE OR REPLACE TABLE lumina_gold.estacionalidad AS
  WITH m AS (
    SELECT fuente, unidad_negocio, EXTRACT(MONTH FROM fecha) AS mes_del_anio, SUM(ingresos_usd) AS ingresos_usd
    FROM lumina_gold.ventas_diarias GROUP BY 1, 2, 3
  )
  SELECT *, ROUND(SAFE_DIVIDE(ingresos_usd, AVG(ingresos_usd) OVER (PARTITION BY fuente, unidad_negocio)), 3) AS indice_estacional
  FROM m;

END;

CALL lumina_gold.sp_construir_gold();

-- Vista desnormalizada para Looker Studio / Superset
CREATE OR REPLACE VIEW lumina_gold.v_ventas_bi AS
SELECT v.fecha_pedido, DATE(v.fecha_pedido) AS fecha, v.fuente, v.canal, v.region_logistica, v.pais,
       v.unidad_negocio, p.nombre AS producto, v.estado, v.cantidad, v.importe_usd, v.flete_usd,
       v.dias_entrega, v.entregado_a_tiempo, c.segmento
FROM lumina_silver.ventas v
LEFT JOIN lumina_silver.productos p USING (producto_key)
LEFT JOIN lumina_gold.cliente_360 c USING (cliente_key, fuente);


SELECT fuente, region_logistica, SUM(pedidos) AS pedidos, ROUND(SUM(ingresos_usd)) AS ingresos_usd
FROM lumina_gold.ventas_diarias GROUP BY 1, 2 ORDER BY 1, 4 DESC;
