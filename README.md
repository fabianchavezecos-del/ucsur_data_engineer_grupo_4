# Arquitectura Big Data para RetailSmart Global (Lumina Retail)

Proyecto del curso **Data Engineering**, Maestría en Ciencia de Datos e IA, Universidad Científica del Sur.
Docente: Anita Quevedo Solidoro. Integrantes: Christian Enrique Rojas Bonifaz y Fabian Andres Chavez Ecos. Lima, diciembre de 2026.

Plataforma de datos que une tres fuentes de ventas (thelook_ecommerce, Olist y UCI Online Retail), procesa eventos en tiempo real y por lotes en una arquitectura medallion (bronze, silver, gold) y sirve cuatro verticales: decisiones en tiempo real, plan diario de inventario, informes OLAP y mantenimiento predictivo. Diseño con prioridad al código abierto, implementado en Google Cloud (Pub/Sub, Dataflow, BigQuery, BigQuery ML, Cloud Run).

## Resultados de la corrida completa (29-dic-2026)

| Fuente | Líneas | Pedidos | Ingresos USD |
|---|---|---|---|
| Olist | 112.650 | 98.666 | 3,96 M |
| thelook | 181.458 | 124.871 | 10,82 M |
| UCI | 536.494 | 23.195 | 17,20 M |

- Tiempo real: 13.746 eventos procesados por Dataflow, 566 métricas por minuto y 200 alertas (8 de cadena de frío crítica).
- ML: ARIMA_PLUS con feriados para el plan de inventario, K-means de 5 segmentos y detección de anomalías en cámaras de frío.
- API FastAPI desplegada en Cloud Run; Dataflow drenado al terminar.

## Cómo correrlo

En Cloud Shell, dentro de esta carpeta, con un proyecto que tenga facturación activa:

```bash
export PROJECT_ID=<tu-proyecto>
bash correr_todo.sh            # ~50-60 min, todo el taller
SIN_STREAMING=1 bash correr_todo.sh   # ~25 min, sin Dataflow
```

Al final: `cloudshell download evidencias.zip`. Para borrar todo: `bash 99_limpieza.sh`. Detalle paso a paso en [GUIA.md](GUIA.md).

## Estructura

| Carpeta | Contenido |
|---|---|
| `00_config.sh`, `01_setup.sh` | Variables, APIs, bucket, datasets, Pub/Sub y permisos |
| `ingesta/` | Descarga de UCI y Olist a Parquet y carga a bronze |
| `sql/` | Bronze, silver, gold, ML, tablas de streaming, mantenimiento predictivo, calidad e integración |
| `streaming/` | Simulador de eventos y pipeline Apache Beam (Dataflow) |
| `gobierno/` | Cuenta de servicio, permisos por capa, seguridad por fila, vista sin PII |
| `api/` | API FastAPI para Cloud Run |
| `orquestacion/` | Consulta programada diaria, DAG de Airflow y snapshots |
| `entregables/` | Informe (Word), presentación (PowerPoint) y Excel del taller |
| `web/` | Página web del proyecto con evidencias |
| `correr_todo.sh`, `completar_pendientes.sh` | Ejecución completa o de pasos pendientes |

## Pendiente

- Paso 9: tablero en Looker Studio (manual).
- Paso 10: la consulta programada requiere autorizar BigQuery Data Transfer con la cuenta del proyecto.
