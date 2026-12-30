# -*- coding: utf-8 -*-
"""
DAG de Apache Airflow (código abierto) para la ruta batch de Lumina Retail.
Sirve en Cloud Composer o en cualquier Airflow con el provider de Google.
Para el taller basta con programar_diario.sh (más barato); este DAG muestra la versión empresarial.
Copia la carpeta sql/ junto al DAG (carpeta dags/ de Composer).
"""
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator

SQL_DIR = Path(__file__).parent / "sql"


def tarea(task_id, archivo):
    return BigQueryInsertJobOperator(
        task_id=task_id, location="US",
        configuration={"query": {"query": (SQL_DIR / archivo).read_text(encoding="utf-8"),
                                 "useLegacySql": False}})


with DAG(
    dag_id="lumina_retail_batch_diario",
    start_date=datetime(2026, 12, 1),
    schedule="0 11 * * *",            # 06:00 hora de Lima
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10)},
    tags=["lumina", "medallion"],
) as dag:
    bronze = tarea("bronze_thelook", "01_bronze_thelook.sql")
    silver = tarea("silver_modelo_unificado", "02_silver.sql")
    gold = tarea("gold_marts", "03_gold.sql")
    ml = tarea("ml_pronostico_y_segmentos", "04_ml.sql")
    calidad = tarea("calidad_datos", "07_calidad_datos.sql")
    bronze >> silver >> gold >> [ml, calidad]
