-- =====================================================================
-- (Opcional) Integra el pipeline del lab anterior:
--   tópico cymbal-retail-eventos-app-lab -> Dataflow -> procesol.Clientes
-- como una 4.ª fuente de pedidos en tiempo real (canal 'tienda_fisica').
-- Requiere que exista procesol.Clientes (ver pipeline-pubsub-bigquery/GUIA.md).
-- =====================================================================
CREATE OR REPLACE VIEW lumina_silver.v_ventas_cymbal_rt AS
SELECT CONCAT('CY-', COALESCE(numero_pedido, GENERATE_UUID())) AS pedido_id,
       'cymbal' AS fuente, 'tienda_fisica' AS canal,
       CONCAT('CY-', cliente) AS cliente_key, producto, proveedor, sucursal AS tienda,
       COALESCE(fecha, fecha_ingesta) AS fecha_pedido,
       CAST(monto_pedido AS FLOAT64) AS importe_usd, CAST(precio_producto AS FLOAT64) AS precio_unitario_usd,
       lumina_silver.fn_unidad_negocio(producto) AS unidad_negocio
FROM procesol.Clientes;

-- Ventas del día: histórico unificado (gold) + pedidos de tiendas que llegan por streaming
CREATE OR REPLACE VIEW lumina_gold.v_ventas_hoy_omnicanal AS
SELECT 'tienda_fisica' AS canal, unidad_negocio, COUNT(DISTINCT pedido_id) AS pedidos, ROUND(SUM(importe_usd), 2) AS ingresos_usd
FROM lumina_silver.v_ventas_cymbal_rt
WHERE DATE(fecha_pedido) = CURRENT_DATE()
GROUP BY 1, 2
UNION ALL
SELECT canal, unidad_negocio, SUM(pedidos), ROUND(SUM(ingresos_usd), 2)
FROM lumina_gold.ventas_diarias
WHERE fecha = CURRENT_DATE()
GROUP BY 1, 2;
