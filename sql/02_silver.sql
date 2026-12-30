-- =====================================================================
-- SILVER: limpieza + MODELO UNIFICADO MULTI-FUENTE (rompe los "silos")
--   thelook (e-commerce EE.UU./global, USD)  -> canal 'ecommerce'
--   Olist   (marketplace Brasil, BRL)         -> canal 'marketplace'
--   UCI     (tienda/mayorista Reino Unido, GBP)-> canal 'tienda_mayorista'
-- Claves conformadas: 'TL-', 'OL-', 'UC-' + id de origen.
-- Se crean funciones (UDF) reutilizables y un procedimiento que reconstruye la capa.
-- =====================================================================

-- ---------- 1. Funciones de negocio reutilizables ----------
-- 12 unidades de negocio de RetailSmart (heurística por palabras clave, en inglés/portugués)
CREATE OR REPLACE FUNCTION lumina_silver.fn_unidad_negocio(txt STRING) RETURNS STRING AS (
  CASE
    WHEN txt IS NULL OR TRIM(txt) = '' THEN 'Sin clasificar'
    WHEN REGEXP_CONTAINS(LOWER(txt), r'electr|computer|phone|telephon|telefon|tablet|laptop|audio|\btv\b|camera|console|games|appliance|cine_foto|pc_gamer|radio') THEN 'Electrónica'
    WHEN REGEXP_CONTAINS(LOWER(txt), r'shoe|sneaker|boot|sandal|calcad|slipper') THEN 'Calzado'
    WHEN REGEXP_CONTAINS(LOWER(txt), r'accessor|\bbag|handbag|wallet|purse|watch|jewel|necklace|bracelet|earring|sunglass|belt|\bhat\b|scarf|luggage|suitcase|umbrella') THEN 'Accesorios'
    WHEN REGEXP_CONTAINS(LOWER(txt), r'fashion|cloth|jean|dress|\btops?\b|\btees?\b|shirt|sweater|hoodie|\bpants?\b|capri|\bshorts?\b|skirt|\bsuits?\b|coat|jacket|outerwear|blazer|legging|intimate|underwear|sock|hosiery|sleep|lounge|swim|maternity|jumpsuit|romper|\bplus\b') THEN 'Moda'
    WHEN REGEXP_CONTAINS(LOWER(txt), r'beauty|health|perfum|cosmet|diaper|hygien|pharma|skin|soap') THEN 'Belleza y Salud'
    WHEN REGEXP_CONTAINS(LOWER(txt), r'sport|active|fitness|bike|cycling|camping|leisure') THEN 'Deportes'
    WHEN REGEXP_CONTAINS(LOWER(txt), r'toy|baby|kid|child|doll|game|puzzle') THEN 'Juguetes y Bebés'
    WHEN REGEXP_CONTAINS(LOWER(txt), r'book|stationer|office|\barts?\b|\bpens?\b|pencil|notebook|paper|card\b|cards|wrap') THEN 'Librería y Oficina'
    WHEN REGEXP_CONTAINS(LOWER(txt), r'\bpet|garden|flower|plant|seed') THEN 'Mascotas y Jardín'
    WHEN REGEXP_CONTAINS(LOWER(txt), r'construction|tool|auto|hardware|security|signaling|industry|agro') THEN 'Ferretería y Auto'
    WHEN REGEXP_CONTAINS(LOWER(txt), r'home|house|bed|bath|table|furniture|decor|kitchen|holder|candle|mug|cup|plate|bowl|lamp|light|frame|cushion|clock|towel|jar|\btin\b|box|christmas|party|bunting|ornament|heart|vintage|glass|bottle|cake|tea') THEN 'Hogar'
    WHEN REGEXP_CONTAINS(LOWER(txt), r'food|drink|beverage|wine|coffee|grocer|chocolate|sweet') THEN 'Alimentos y Bebidas'
    ELSE 'Sin clasificar'
  END
);

-- Normaliza nombres de país entre fuentes
CREATE OR REPLACE FUNCTION lumina_silver.fn_pais(p STRING) RETURNS STRING AS (
  CASE TRIM(p)
    WHEN 'Brazil' THEN 'Brasil'      WHEN 'USA' THEN 'United States'
    WHEN 'EIRE' THEN 'Ireland'       WHEN 'España' THEN 'Spain'
    WHEN 'Deutschland' THEN 'Germany' WHEN 'RSA' THEN 'South Africa'
    ELSE TRIM(p)
  END
);

-- 8 regiones logísticas de RetailSmart
CREATE OR REPLACE FUNCTION lumina_silver.fn_region_logistica(pais STRING, estado STRING) RETURNS STRING AS (
  CASE
    WHEN pais IN ('United States','Canada','Mexico') THEN 'R1-Norteamérica'
    WHEN pais = 'Brasil' AND estado = 'SP' THEN 'R2-Brasil São Paulo'
    WHEN pais = 'Brasil' AND estado IN ('RJ','MG','ES') THEN 'R3-Brasil Sudeste'
    WHEN pais = 'Brasil' THEN 'R4-Brasil Sur, Norte y Nordeste'
    WHEN pais IN ('Colombia','Argentina','Chile','Peru','Perú','Ecuador','Uruguay') THEN 'R5-Latam'
    WHEN pais IN ('United Kingdom','Ireland','Channel Islands') THEN 'R6-Reino Unido e Irlanda'
    WHEN pais IN ('France','Germany','Spain','Belgium','Poland','Austria','Netherlands','Norway','Switzerland',
                  'Portugal','Italy','Lithuania','Iceland','Denmark','Cyprus','Sweden','Finland','Greece',
                  'Czech Republic','Malta','European Community') THEN 'R7-Europa continental'
    ELSE 'R8-Asia-Pacífico y otros'
  END
);

-- Estados de pedido homologados
CREATE OR REPLACE FUNCTION lumina_silver.fn_estado(s STRING) RETURNS STRING AS (
  CASE LOWER(TRIM(s))
    WHEN 'complete' THEN 'entregado'  WHEN 'delivered' THEN 'entregado'
    WHEN 'shipped' THEN 'enviado'
    WHEN 'cancelled' THEN 'cancelado' WHEN 'canceled' THEN 'cancelado' WHEN 'unavailable' THEN 'cancelado'
    WHEN 'returned' THEN 'devuelto'
    ELSE 'en_proceso'
  END
);

-- ---------- 2. Tipo de cambio (promedios anuales aproximados, fuente: bancos centrales) ----------
CREATE OR REPLACE TABLE lumina_silver.tipo_cambio
OPTIONS(description="USD por unidad de moneda, promedio anual aproximado. Ajustar con datos oficiales si se requiere.") AS
SELECT * FROM UNNEST([
  STRUCT('BRL' AS moneda, 2016 AS anio, 0.287 AS usd_por_unidad),
  ('BRL', 2017, 0.313), ('BRL', 2018, 0.274),
  ('GBP', 2010, 1.546), ('GBP', 2011, 1.604)
]);

-- ---------- 3. Procedimiento que construye toda la capa silver ----------
CREATE OR REPLACE PROCEDURE lumina_silver.sp_construir_silver()
BEGIN

  -- 3.1 CLIENTES unificados (sin PII en claro: el email se guarda como hash SHA-256)
  CREATE OR REPLACE TABLE lumina_silver.clientes
  CLUSTER BY fuente, region_logistica
  OPTIONS(description="Clientes de las 3 fuentes con clave conformada cliente_key") AS
  WITH tl AS (
    SELECT CONCAT('TL-', CAST(id AS STRING)) AS cliente_key, 'thelook' AS fuente, CAST(id AS STRING) AS cliente_id_origen,
           lumina_silver.fn_pais(country) AS pais, state AS estado, city AS ciudad, age AS edad, gender AS genero,
           traffic_source AS canal_adquisicion, CAST(created_at AS TIMESTAMP) AS fecha_alta,
           TO_HEX(SHA256(LOWER(email))) AS email_hash
    FROM lumina_bronze.thelook_users
  ),
  ol AS (
    SELECT CONCAT('OL-', c.customer_unique_id) AS cliente_key, 'olist' AS fuente, c.customer_unique_id AS cliente_id_origen,
           'Brasil' AS pais, ANY_VALUE(c.customer_state) AS estado, ANY_VALUE(c.customer_city) AS ciudad,
           CAST(NULL AS INT64) AS edad, CAST(NULL AS STRING) AS genero, 'marketplace' AS canal_adquisicion,
           MIN(CAST(o.order_purchase_timestamp AS TIMESTAMP)) AS fecha_alta, CAST(NULL AS STRING) AS email_hash
    FROM lumina_bronze.olist_customers c
    LEFT JOIN lumina_bronze.olist_orders o USING (customer_id)
    GROUP BY c.customer_unique_id
  ),
  uc AS (
    SELECT CONCAT('UC-', CustomerID) AS cliente_key, 'uci' AS fuente, CustomerID AS cliente_id_origen,
           lumina_silver.fn_pais(APPROX_TOP_COUNT(Country, 1)[OFFSET(0)].value) AS pais,
           CAST(NULL AS STRING) AS estado, CAST(NULL AS STRING) AS ciudad, CAST(NULL AS INT64) AS edad,
           CAST(NULL AS STRING) AS genero, 'tienda_mayorista' AS canal_adquisicion,
           MIN(CAST(InvoiceDate AS TIMESTAMP)) AS fecha_alta, CAST(NULL AS STRING) AS email_hash
    FROM lumina_bronze.uci_online_retail
    WHERE CustomerID IS NOT NULL AND CustomerID NOT IN ('None', 'nan', '')
    GROUP BY CustomerID
  )
  SELECT *, lumina_silver.fn_region_logistica(pais, estado) AS region_logistica, CURRENT_TIMESTAMP() AS _actualizado
  FROM (SELECT * FROM tl UNION ALL SELECT * FROM ol UNION ALL SELECT * FROM uc);

  -- 3.2 PRODUCTOS unificados con unidad de negocio (catálogo común)
  CREATE OR REPLACE TABLE lumina_silver.productos
  CLUSTER BY unidad_negocio, fuente
  OPTIONS(description="Catálogo unificado; unidad_negocio = 12 unidades de RetailSmart") AS
  WITH tl AS (
    SELECT CONCAT('TL-', CAST(id AS STRING)) AS producto_key, 'thelook' AS fuente, CAST(id AS STRING) AS producto_id_origen,
           name AS nombre, category AS categoria_origen, brand AS marca,
           CAST(retail_price AS FLOAT64) AS precio_lista_usd, CAST(cost AS FLOAT64) AS costo_usd,
           CAST(NULL AS FLOAT64) AS peso_g, CAST(NULL AS FLOAT64) AS volumen_cm3,
           CAST(distribution_center_id AS STRING) AS centro_distribucion_id
    FROM lumina_bronze.thelook_products
  ),
  ol AS (
    SELECT CONCAT('OL-', p.product_id), 'olist', p.product_id,
           COALESCE(t.product_category_name_english, p.product_category_name),
           COALESCE(t.product_category_name_english, p.product_category_name), CAST(NULL AS STRING),
           CAST(NULL AS FLOAT64), CAST(NULL AS FLOAT64),
           CAST(p.product_weight_g AS FLOAT64),
           CAST(p.product_length_cm * p.product_height_cm * p.product_width_cm AS FLOAT64),
           CAST(NULL AS STRING)
    FROM lumina_bronze.olist_products p
    LEFT JOIN lumina_bronze.olist_category_translation t USING (product_category_name)
  ),
  uc AS (
    SELECT CONCAT('UC-', StockCode), 'uci', StockCode,
           ANY_VALUE(Description), CAST(NULL AS STRING), CAST(NULL AS STRING),
           APPROX_QUANTILES(UnitPrice * 1.6, 2)[OFFSET(1)], CAST(NULL AS FLOAT64),
           CAST(NULL AS FLOAT64), CAST(NULL AS FLOAT64), 'UK-WH'
    FROM lumina_bronze.uci_online_retail
    WHERE UnitPrice > 0
    GROUP BY StockCode
  )
  SELECT *, lumina_silver.fn_unidad_negocio(COALESCE(categoria_origen, nombre)) AS unidad_negocio,
         CURRENT_TIMESTAMP() AS _actualizado
  FROM (SELECT * FROM tl UNION ALL SELECT * FROM ol UNION ALL SELECT * FROM uc);

  -- 3.3 VENTAS unificadas (grano: línea de pedido), importes en USD
  CREATE OR REPLACE TABLE lumina_silver.ventas
  PARTITION BY TIMESTAMP_TRUNC(fecha_pedido, MONTH)
  CLUSTER BY fuente, region_logistica, unidad_negocio
  OPTIONS(description="Hecho de ventas unificado de thelook, Olist y UCI (USD)") AS
  WITH tl AS (
    SELECT CONCAT('TL-', CAST(oi.id AS STRING)) AS linea_id, 'thelook' AS fuente, 'ecommerce' AS canal,
           CONCAT('TL-', CAST(oi.order_id AS STRING)) AS pedido_id,
           CONCAT('TL-', CAST(oi.user_id AS STRING)) AS cliente_key,
           CONCAT('TL-', CAST(oi.product_id AS STRING)) AS producto_key,
           CAST(oi.created_at AS TIMESTAMP) AS fecha_pedido, CAST(oi.shipped_at AS TIMESTAMP) AS fecha_envio,
           CAST(oi.delivered_at AS TIMESTAMP) AS fecha_entrega, CAST(NULL AS TIMESTAMP) AS fecha_entrega_estimada,
           lumina_silver.fn_estado(oi.status) AS estado, 1 AS cantidad, 'USD' AS moneda,
           CAST(oi.sale_price AS FLOAT64) AS precio_unitario_origen,
           CAST(oi.sale_price AS FLOAT64) AS precio_unitario_usd,
           CAST(oi.sale_price AS FLOAT64) AS importe_usd,
           CAST(NULL AS FLOAT64) AS flete_usd,
           CONCAT('DC-', CAST(p.distribution_center_id AS STRING)) AS origen_despacho,
           lumina_silver.fn_pais(u.country) AS pais, u.state AS estado_geo
    FROM lumina_bronze.thelook_order_items oi
    LEFT JOIN lumina_bronze.thelook_products p ON p.id = oi.product_id
    LEFT JOIN lumina_bronze.thelook_users u ON u.id = oi.user_id
  ),
  ol AS (
    SELECT CONCAT('OL-', i.order_id, '-', CAST(i.order_item_id AS STRING)), 'olist', 'marketplace',
           CONCAT('OL-', i.order_id), CONCAT('OL-', c.customer_unique_id), CONCAT('OL-', i.product_id),
           CAST(o.order_purchase_timestamp AS TIMESTAMP), CAST(o.order_delivered_carrier_date AS TIMESTAMP),
           CAST(o.order_delivered_customer_date AS TIMESTAMP), CAST(o.order_estimated_delivery_date AS TIMESTAMP),
           lumina_silver.fn_estado(o.order_status), 1, 'BRL',
           CAST(i.price AS FLOAT64), i.price * fx.usd_por_unidad, i.price * fx.usd_por_unidad,
           i.freight_value * fx.usd_por_unidad,
           CONCAT('SELLER-', i.seller_id), 'Brasil', c.customer_state
    FROM lumina_bronze.olist_order_items i
    JOIN lumina_bronze.olist_orders o USING (order_id)
    JOIN lumina_bronze.olist_customers c USING (customer_id)
    LEFT JOIN lumina_silver.tipo_cambio fx
      ON fx.moneda = 'BRL' AND fx.anio = EXTRACT(YEAR FROM CAST(o.order_purchase_timestamp AS TIMESTAMP))
  ),
  uc AS (
    SELECT CONCAT('UC-', r.InvoiceNo, '-', r.StockCode, '-',
                  CAST(ROW_NUMBER() OVER (PARTITION BY r.InvoiceNo, r.StockCode ORDER BY r.InvoiceDate) AS STRING)),
           'uci', 'tienda_mayorista', CONCAT('UC-', r.InvoiceNo),
           IF(r.CustomerID IS NULL OR r.CustomerID IN ('None','nan',''), NULL, CONCAT('UC-', r.CustomerID)),
           CONCAT('UC-', r.StockCode),
           CAST(r.InvoiceDate AS TIMESTAMP), CAST(NULL AS TIMESTAMP), CAST(NULL AS TIMESTAMP), CAST(NULL AS TIMESTAMP),
           IF(STARTS_WITH(r.InvoiceNo, 'C'), 'cancelado', 'entregado'),
           CAST(ABS(r.Quantity) AS INT64), 'GBP',
           CAST(r.UnitPrice AS FLOAT64), r.UnitPrice * fx.usd_por_unidad,
           ABS(r.Quantity) * r.UnitPrice * fx.usd_por_unidad, CAST(NULL AS FLOAT64),
           'UK-WH', lumina_silver.fn_pais(r.Country), CAST(NULL AS STRING)
    FROM lumina_bronze.uci_online_retail r
    LEFT JOIN lumina_silver.tipo_cambio fx
      ON fx.moneda = 'GBP' AND fx.anio = EXTRACT(YEAR FROM CAST(r.InvoiceDate AS TIMESTAMP))
    WHERE r.Quantity != 0 AND r.UnitPrice > 0
      -- códigos que no son productos (gastos de envío, ajustes, comisiones)
      AND r.StockCode NOT IN ('POST','DOT','D','M','C2','CRUK','BANK CHARGES','AMAZONFEE','PADS','B','S')
  ),
  todas AS (SELECT * FROM tl UNION ALL SELECT * FROM ol UNION ALL SELECT * FROM uc)
  SELECT t.* EXCEPT (estado_geo),
         lumina_silver.fn_region_logistica(t.pais, t.estado_geo) AS region_logistica,
         COALESCE(p.unidad_negocio, 'Sin clasificar') AS unidad_negocio,
         ROUND(TIMESTAMP_DIFF(t.fecha_entrega, t.fecha_pedido, HOUR) / 24, 2) AS dias_entrega,
         IF(t.fecha_entrega_estimada IS NULL OR t.fecha_entrega IS NULL, NULL,
            t.fecha_entrega <= t.fecha_entrega_estimada) AS entregado_a_tiempo,
         CURRENT_TIMESTAMP() AS _actualizado
  FROM todas t
  LEFT JOIN lumina_silver.productos p USING (producto_key);

  -- 3.4 CLICKSTREAM (thelook events) para el embudo de conversión
  CREATE OR REPLACE TABLE lumina_silver.eventos_web
  PARTITION BY DATE(fecha_evento)
  CLUSTER BY tipo_evento, canal_trafico AS
  SELECT CAST(id AS STRING) AS evento_id, session_id AS sesion_id,
         IF(user_id IS NULL, NULL, CONCAT('TL-', CAST(user_id AS STRING))) AS cliente_key,
         CAST(created_at AS TIMESTAMP) AS fecha_evento, event_type AS tipo_evento,
         traffic_source AS canal_trafico, browser AS navegador, city AS ciudad, state AS estado,
         IF(REGEXP_CONTAINS(uri, r'^/product/\d+'), CONCAT('TL-', REGEXP_EXTRACT(uri, r'^/product/(\d+)')), NULL) AS producto_key
  FROM lumina_bronze.thelook_events
  WHERE created_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 3 * 365 DAY);  -- máx. 4000 particiones diarias

  -- 3.5 INVENTARIO por centro de distribución
  CREATE OR REPLACE TABLE lumina_silver.inventario
  CLUSTER BY centro_distribucion, unidad_negocio AS
  SELECT CAST(ii.id AS STRING) AS item_id, CONCAT('TL-', CAST(ii.product_id AS STRING)) AS producto_key,
         dc.name AS centro_distribucion, dc.latitude, dc.longitude,
         CAST(ii.created_at AS TIMESTAMP) AS fecha_ingreso, CAST(ii.sold_at AS TIMESTAMP) AS fecha_venta,
         CAST(ii.cost AS FLOAT64) AS costo_usd, ii.sold_at IS NULL AS en_stock,
         TIMESTAMP_DIFF(COALESCE(CAST(ii.sold_at AS TIMESTAMP), CURRENT_TIMESTAMP()), CAST(ii.created_at AS TIMESTAMP), DAY) AS dias_en_stock,
         lumina_silver.fn_unidad_negocio(ii.product_category) AS unidad_negocio
  FROM lumina_bronze.thelook_inventory_items ii
  LEFT JOIN lumina_bronze.thelook_distribution_centers dc ON dc.id = ii.product_distribution_center_id;

END;

CALL lumina_silver.sp_construir_silver();

-- Control rápido
SELECT fuente, COUNT(*) AS lineas, COUNT(DISTINCT pedido_id) AS pedidos,
       ROUND(SUM(importe_usd)) AS ingresos_usd, MIN(fecha_pedido) AS desde, MAX(fecha_pedido) AS hasta
FROM lumina_silver.ventas GROUP BY fuente ORDER BY fuente;
