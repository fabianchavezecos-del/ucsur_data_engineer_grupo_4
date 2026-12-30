-- =====================================================================
-- BRONZE: copia cruda de bigquery-public-data.thelook_ecommerce
-- (e-commerce + clickstream + inventario + centros de distribución)
-- Se agrega _fuente y _fecha_carga para trazabilidad (linaje).
-- Ejecutar con default project = tu proyecto, ubicación US.
-- =====================================================================
CREATE OR REPLACE TABLE lumina_bronze.thelook_users
OPTIONS(description="Clientes thelook (crudo). Contiene PII: email, dirección.") AS
SELECT *, 'thelook' AS _fuente, CURRENT_TIMESTAMP() AS _fecha_carga
FROM `bigquery-public-data.thelook_ecommerce.users`;

CREATE OR REPLACE TABLE lumina_bronze.thelook_orders
PARTITION BY TIMESTAMP_TRUNC(created_at, MONTH) AS
SELECT *, 'thelook' AS _fuente, CURRENT_TIMESTAMP() AS _fecha_carga
FROM `bigquery-public-data.thelook_ecommerce.orders`;

CREATE OR REPLACE TABLE lumina_bronze.thelook_order_items
PARTITION BY TIMESTAMP_TRUNC(created_at, MONTH) AS
SELECT *, 'thelook' AS _fuente, CURRENT_TIMESTAMP() AS _fecha_carga
FROM `bigquery-public-data.thelook_ecommerce.order_items`;

CREATE OR REPLACE TABLE lumina_bronze.thelook_products AS
SELECT *, 'thelook' AS _fuente, CURRENT_TIMESTAMP() AS _fecha_carga
FROM `bigquery-public-data.thelook_ecommerce.products`;

CREATE OR REPLACE TABLE lumina_bronze.thelook_inventory_items
PARTITION BY TIMESTAMP_TRUNC(created_at, MONTH) AS
SELECT *, 'thelook' AS _fuente, CURRENT_TIMESTAMP() AS _fecha_carga
FROM `bigquery-public-data.thelook_ecommerce.inventory_items`;

CREATE OR REPLACE TABLE lumina_bronze.thelook_distribution_centers AS
SELECT id, name, latitude, longitude, 'thelook' AS _fuente, CURRENT_TIMESTAMP() AS _fecha_carga
FROM `bigquery-public-data.thelook_ecommerce.distribution_centers`;

-- Clickstream (la tabla más grande). Particionada por mes y clusterizada para abaratar consultas.
CREATE OR REPLACE TABLE lumina_bronze.thelook_events
PARTITION BY TIMESTAMP_TRUNC(created_at, MONTH)
CLUSTER BY event_type, traffic_source AS
SELECT *, 'thelook' AS _fuente, CURRENT_TIMESTAMP() AS _fecha_carga
FROM `bigquery-public-data.thelook_ecommerce.events`;
