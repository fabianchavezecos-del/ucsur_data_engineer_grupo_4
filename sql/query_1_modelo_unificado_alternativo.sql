-- 0. Dataset de destino (debe crearse antes de la función permanente) ----
CREATE SCHEMA IF NOT EXISTS `project-5ba7d6e7-08dc-40f8-935.unified` OPTIONS (location = 'US');

-- Función permanente: categoría macro (heurística por palabras clave).
-- Corregido: cada palabra se busca al inicio de una palabra, para que 'art' no caiga en 'party' ni 'tin' en 'vintage',
-- 'market_place' ya no va a Alimentos y Moda va antes de Deportes ('Suits & Sport Coats').
CREATE OR REPLACE FUNCTION `project-5ba7d6e7-08dc-40f8-935.unified.macro_cat`(s STRING) AS (
  CASE
    WHEN s IS NULL THEN 'Otros'
    WHEN REGEXP_CONTAINS(LOWER(s), r'(^|[^a-z])(electronic|computer|telephony|phone|console|audio|tablet|pc_gamer|cine_photo|dvd|music|tv|camera)') THEN 'Electrónica'
    WHEN REGEXP_CONTAINS(LOWER(s), r'(^|[^a-z])(health|beauty|perfum|cosmetic|diaper|hygiene)') THEN 'Salud y belleza'
    WHEN REGEXP_CONTAINS(LOWER(s), r'(^|[^a-z])(fashion|apparel|clothing|shoes?|jeans?|pants?|shorts|socks?|swim|wear|underwear|dress(es)?|skirts?|outerwear|jackets?|sweaters?|tops|tees|leggings?|maternity|intimates?|suits?|blazers?|active|sleep|lounge|plus|rompers?|hoodies?|jumpsuits?|capris?|accessories|jewel(ry|lery)?|watch(es)?|luggage|handbags?|scarf)($|[^a-z])') THEN 'Moda y accesorios'  -- palabra completa
    WHEN REGEXP_CONTAINS(LOWER(s), r'(^|[^a-z])(furniture|decor|home|house|bed_bath|kitchen|garden|tool|candle|holder|lantern|cushion|frame|mug|cup|teapot|vase|clock|lamp|light|storage|hook|bowl|plate|tins?|christmas|heart)') THEN 'Hogar y decoración'
    WHEN REGEXP_CONTAINS(LOWER(s), r'(^|[^a-z])(sport|leisure|toy|baby|cool_stuff|party|fun|game)') THEN 'Deportes, juguetes y ocio'
    WHEN REGEXP_CONTAINS(LOWER(s), r'(^|[^a-z])(book|stationery|office|paper|card|art|craft|pen|notebook)') THEN 'Libros y papelería'
    WHEN REGEXP_CONTAINS(LOWER(s), r'(^|[^a-z])(pet)') THEN 'Mascotas'
    WHEN REGEXP_CONTAINS(LOWER(s), r'(^|[^a-z])(food|drink|beverage)') THEN 'Alimentos y bebidas'
    WHEN REGEXP_CONTAINS(LOWER(s), r'(^|[^a-z])(auto|car_)') THEN 'Automotriz'
    ELSE 'Otros'
  END
);

-- 1. Tipos de cambio aproximados (promedios anuales, USD por 1 unidad) ----
-- REEMPLAZAR por tasas oficiales si necesitas precisión.
CREATE OR REPLACE TABLE `project-5ba7d6e7-08dc-40f8-935.unified.dim_fx` AS
SELECT * FROM UNNEST([
  STRUCT('USD' AS currency, 2010 AS year, 1.0000 AS usd_rate),
  ('USD', 2011, 1.0), ('USD', 2016, 1.0), ('USD', 2017, 1.0), ('USD', 2018, 1.0),
  ('USD', 2019, 1.0), ('USD', 2020, 1.0), ('USD', 2021, 1.0), ('USD', 2022, 1.0),
  ('USD', 2023, 1.0), ('USD', 2024, 1.0), ('USD', 2025, 1.0), ('USD', 2026, 1.0),
  ('GBP', 2010, 1.546), ('GBP', 2011, 1.604),
  ('BRL', 2016, 0.288), ('BRL', 2017, 0.313), ('BRL', 2018, 0.274)
]);

-- 2. Tabla de hechos unificada -------------------------------------------
CREATE OR REPLACE TABLE `project-5ba7d6e7-08dc-40f8-935.unified.fact_order_items`
PARTITION BY DATE_TRUNC(order_date, MONTH)  -- mensual: diario se acerca al límite de 4.000 particiones
CLUSTER BY source, country AS
WITH thelook AS (
  SELECT
    'thelook' AS source,
    CAST(oi.order_id AS STRING) AS order_id,
    CONCAT('thelook_', CAST(oi.user_id AS STRING)) AS customer_key,
    CONCAT('thelook_', CAST(oi.product_id AS STRING)) AS product_key,
    DATE(oi.created_at) AS order_date,
    u.country AS country,
    u.state AS state,
    p.name AS product_name,
    p.category AS category_raw,
    1 AS quantity,
    oi.sale_price AS unit_price,
    oi.sale_price AS total_amount,
    'USD' AS currency,
    oi.status AS order_status_raw,
    LOWER(oi.status) NOT IN ('cancelled', 'returned') AS is_valid
  FROM `bigquery-public-data.thelook_ecommerce.order_items` oi
  JOIN `bigquery-public-data.thelook_ecommerce.users` u ON u.id = oi.user_id
  JOIN `bigquery-public-data.thelook_ecommerce.products` p ON p.id = oi.product_id
),
olist AS (
  SELECT
    'olist' AS source,
    oi.order_id AS order_id,
    CONCAT('olist_', c.customer_unique_id) AS customer_key,
    CONCAT('olist_', oi.product_id) AS product_key,
    DATE(SAFE_CAST(o.order_purchase_timestamp AS TIMESTAMP)) AS order_date,
    'Brasil' AS country,  -- igual que thelook
    c.customer_state AS state,
    CAST(NULL AS STRING) AS product_name,
    COALESCE(t.product_category_name_english, pr.product_category_name) AS category_raw,
    1 AS quantity,
    oi.price AS unit_price,
    oi.price AS total_amount,
    'BRL' AS currency,
    o.order_status AS order_status_raw,
    o.order_status NOT IN ('canceled', 'unavailable') AS is_valid
  FROM `project-5ba7d6e7-08dc-40f8-935.olist_brazilian_ecommerce.olist_order_items_dataset` oi
  JOIN `project-5ba7d6e7-08dc-40f8-935.olist_brazilian_ecommerce.olist_orders_dataset` o USING (order_id)
  JOIN `project-5ba7d6e7-08dc-40f8-935.olist_brazilian_ecommerce.olist_customers_dataset` c USING (customer_id)
  LEFT JOIN `project-5ba7d6e7-08dc-40f8-935.olist_brazilian_ecommerce.olist_products_dataset` pr USING (product_id)
  LEFT JOIN `project-5ba7d6e7-08dc-40f8-935.olist_brazilian_ecommerce.product_category_name_translation` t
    ON t.product_category_name = pr.product_category_name
),
uci AS (
  SELECT
    'uci' AS source,
    CAST(InvoiceNo AS STRING) AS order_id,
    IF(CustomerID IS NULL, NULL,
       CONCAT('uci_', CAST(CAST(SAFE_CAST(CAST(CustomerID AS STRING) AS FLOAT64) AS INT64) AS STRING))) AS customer_key,  -- soporta '17850.0'
    CONCAT('uci_', CAST(StockCode AS STRING)) AS product_key,
    DATE(COALESCE(SAFE_CAST(CAST(InvoiceDate AS STRING) AS TIMESTAMP),
                  SAFE.PARSE_TIMESTAMP('%m/%d/%Y %H:%M', CAST(InvoiceDate AS STRING)))) AS order_date,  -- soporta '12/1/2010 8:26'
    Country AS country,
    CAST(NULL AS STRING) AS state,
    Description AS product_name,
    Description AS category_raw,
    Quantity AS quantity,
    UnitPrice AS unit_price,
    Quantity * UnitPrice AS total_amount,
    'GBP' AS currency,
    IF(STARTS_WITH(CAST(InvoiceNo AS STRING), 'C'), 'cancelled', 'completed') AS order_status_raw,
    NOT STARTS_WITH(CAST(InvoiceNo AS STRING), 'C')
      AND Quantity > 0 AND UnitPrice > 0
      AND REGEXP_CONTAINS(CAST(StockCode AS STRING), r'^[0-9]{5}') AS is_valid
  FROM `project-5ba7d6e7-08dc-40f8-935.uci_online_retail.online_retail`
),
unioned AS (
  SELECT * FROM thelook
  UNION ALL SELECT * FROM olist
  UNION ALL SELECT * FROM uci
)
SELECT
  u.*,
  `project-5ba7d6e7-08dc-40f8-935.unified.macro_cat`(u.category_raw) AS category,
  ROUND(u.total_amount * COALESCE(fx.usd_rate, 1.0), 2) AS total_amount_usd
FROM unioned u
LEFT JOIN `project-5ba7d6e7-08dc-40f8-935.unified.dim_fx` fx
  ON fx.currency = u.currency AND fx.year = EXTRACT(YEAR FROM u.order_date);

-- 3. Dimensiones ----------------------------------------------------------
CREATE OR REPLACE TABLE `project-5ba7d6e7-08dc-40f8-935.unified.dim_customer` AS
SELECT
  customer_key,
  source,
  ANY_VALUE(country) AS country,
  ANY_VALUE(state) AS state,
  MIN(order_date) AS first_order_date,
  MAX(order_date) AS last_order_date,
  COUNT(DISTINCT order_id) AS orders,
  SUM(total_amount_usd) AS revenue_usd
FROM `project-5ba7d6e7-08dc-40f8-935.unified.fact_order_items`
WHERE is_valid AND customer_key IS NOT NULL
GROUP BY customer_key, source;

CREATE OR REPLACE TABLE `project-5ba7d6e7-08dc-40f8-935.unified.dim_product` AS
SELECT
  product_key,
  source,
  ANY_VALUE(product_name) AS product_name,
  ANY_VALUE(category_raw) AS category_raw,
  ANY_VALUE(category) AS category,
  COUNT(*) AS lines_sold
FROM `project-5ba7d6e7-08dc-40f8-935.unified.fact_order_items`
WHERE is_valid
GROUP BY product_key, source;

CREATE OR REPLACE TABLE `project-5ba7d6e7-08dc-40f8-935.unified.dim_date` AS
SELECT
  d AS date,
  EXTRACT(YEAR FROM d) AS year,
  EXTRACT(QUARTER FROM d) AS quarter,
  EXTRACT(MONTH FROM d) AS month,
  DATE_TRUNC(d, MONTH) AS month_start,
  EXTRACT(DAYOFWEEK FROM d) AS day_of_week
FROM UNNEST(GENERATE_DATE_ARRAY('2010-01-01', '2026-12-31')) AS d;

-- 4. Vistas analíticas ----------------------------------------------------
CREATE OR REPLACE VIEW `project-5ba7d6e7-08dc-40f8-935.unified.v_ventas_mensuales` AS
SELECT
  source,
  country,
  category,
  DATE_TRUNC(order_date, MONTH) AS month,
  COUNT(DISTINCT order_id) AS orders,
  COUNT(DISTINCT customer_key) AS customers,
  SUM(quantity) AS units,
  SUM(total_amount_usd) AS revenue_usd,
  SAFE_DIVIDE(SUM(total_amount_usd), COUNT(DISTINCT order_id)) AS avg_ticket_usd
FROM `project-5ba7d6e7-08dc-40f8-935.unified.fact_order_items`
WHERE is_valid
GROUP BY source, country, category, month;

CREATE OR REPLACE VIEW `project-5ba7d6e7-08dc-40f8-935.unified.v_rfm` AS
WITH ref AS (
  SELECT source, MAX(order_date) AS ref_date
  FROM `project-5ba7d6e7-08dc-40f8-935.unified.fact_order_items`
  WHERE is_valid
  GROUP BY source
),
base AS (
  SELECT
    f.source,
    f.customer_key,
    DATE_DIFF(ANY_VALUE(r.ref_date), MAX(f.order_date), DAY) AS recency_days,
    COUNT(DISTINCT f.order_id) AS frequency,
    SUM(f.total_amount_usd) AS monetary_usd
  FROM `project-5ba7d6e7-08dc-40f8-935.unified.fact_order_items` f
  JOIN ref r USING (source)
  WHERE f.is_valid AND f.customer_key IS NOT NULL
  GROUP BY f.source, f.customer_key
)
SELECT
  *,
  NTILE(5) OVER (PARTITION BY source ORDER BY recency_days DESC) AS r_score,
  NTILE(5) OVER (PARTITION BY source ORDER BY frequency ASC) AS f_score,
  NTILE(5) OVER (PARTITION BY source ORDER BY monetary_usd ASC) AS m_score
FROM base;

CREATE OR REPLACE VIEW `project-5ba7d6e7-08dc-40f8-935.unified.v_cohortes_retencion` AS
WITH first_purchase AS (
  SELECT source, customer_key, DATE_TRUNC(MIN(order_date), MONTH) AS cohort_month
  FROM `project-5ba7d6e7-08dc-40f8-935.unified.fact_order_items`
  WHERE is_valid AND customer_key IS NOT NULL
  GROUP BY source, customer_key
),
activity AS (
  SELECT DISTINCT source, customer_key, DATE_TRUNC(order_date, MONTH) AS activity_month
  FROM `project-5ba7d6e7-08dc-40f8-935.unified.fact_order_items`
  WHERE is_valid AND customer_key IS NOT NULL
),
cohort AS (
  SELECT
    fp.source,
    fp.cohort_month,
    DATE_DIFF(a.activity_month, fp.cohort_month, MONTH) AS month_n,
    COUNT(DISTINCT a.customer_key) AS customers
  FROM first_purchase fp
  JOIN activity a USING (source, customer_key)
  GROUP BY fp.source, fp.cohort_month, month_n
)
SELECT
  *,
  SAFE_DIVIDE(
    customers,
    FIRST_VALUE(customers) OVER (PARTITION BY source, cohort_month ORDER BY month_n)
  ) AS retention
FROM cohort;


-- Control: no deben quedar fechas nulas
-- SELECT source, COUNTIF(order_date IS NULL) sin_fecha, COUNT(*) filas FROM `project-5ba7d6e7-08dc-40f8-935.unified.fact_order_items` GROUP BY 1;
