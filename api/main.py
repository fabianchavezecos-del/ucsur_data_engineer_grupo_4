# -*- coding: utf-8 -*-
"""
API de datos de Lumina Retail (interoperabilidad con la App del cliente y sistemas internos).
FastAPI (código abierto) sobre Cloud Run; lee SOLO la capa gold de BigQuery.
Documentación interactiva automática en /docs (OpenAPI).
"""
import os
import time
from typing import Optional

from fastapi import FastAPI, HTTPException, Query
from google.cloud import bigquery

PROJECT_ID = os.environ.get("PROJECT_ID")
bq = bigquery.Client(project=PROJECT_ID)
app = FastAPI(title="Lumina Retail Data API", version="1.0",
              description="Servicios de datos del back-end inteligente de Lumina Retail")

_cache: dict = {}
TTL_SEG = int(os.environ.get("CACHE_TTL", "60"))   # caché simple: abarata consultas repetidas en picos


def consultar(sql: str, params: list, ttl: int = TTL_SEG):
    clave = (sql, tuple((p.name, p.value) for p in params))
    hit = _cache.get(clave)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    cfg = bigquery.QueryJobConfig(query_parameters=params, use_query_cache=True)
    filas = [dict(r) for r in bq.query(sql, job_config=cfg).result()]
    for f in filas:   # fechas a texto ISO para JSON
        for k, v in f.items():
            if hasattr(v, "isoformat"):
                f[k] = v.isoformat()
    _cache[clave] = (time.time(), filas)
    return filas


@app.get("/salud")
def salud():
    return {"estado": "ok"}


@app.get("/kpis/ventas")
def kpis_ventas(region: Optional[str] = None, unidad_negocio: Optional[str] = None,
                fuente: str = "thelook", dias: int = Query(30, ge=1, le=3650)):
    sql = """
      SELECT fecha, SUM(pedidos) pedidos, SUM(unidades) unidades, ROUND(SUM(ingresos_usd),2) ingresos_usd
      FROM `lumina_gold.ventas_diarias`
      WHERE fuente = @fuente
        AND fecha >= DATE_SUB((SELECT MAX(fecha) FROM `lumina_gold.ventas_diarias` WHERE fuente=@fuente), INTERVAL @dias DAY)
        AND (@region IS NULL OR region_logistica = @region)
        AND (@unidad IS NULL OR unidad_negocio = @unidad)
      GROUP BY fecha ORDER BY fecha"""
    return consultar(sql, [bigquery.ScalarQueryParameter("fuente", "STRING", fuente),
                           bigquery.ScalarQueryParameter("dias", "INT64", dias),
                           bigquery.ScalarQueryParameter("region", "STRING", region),
                           bigquery.ScalarQueryParameter("unidad", "STRING", unidad_negocio)])


@app.get("/clientes/{cliente_key}")
def cliente(cliente_key: str):
    """Perfil 360 (RFM + segmento) para personalizar la atención en tienda o en la App."""
    filas = consultar("""SELECT cliente_key, fuente, region_logistica, segmento, recencia_dias, frecuencia,
                                monto_usd, unidad_favorita, canal
                         FROM `lumina_gold.cliente_360` WHERE cliente_key = @k""",
                      [bigquery.ScalarQueryParameter("k", "STRING", cliente_key)], ttl=300)
    if not filas:
        raise HTTPException(404, "cliente no encontrado")
    return filas[0]


@app.get("/stock/centros")
def stock_centros(unidad_negocio: Optional[str] = None):
    return consultar("""SELECT * FROM `lumina_gold.stock_centro`
                        WHERE (@u IS NULL OR unidad_negocio = @u) ORDER BY cobertura_dias""",
                     [bigquery.ScalarQueryParameter("u", "STRING", unidad_negocio)], ttl=600)


@app.get("/stock/tienda/{tienda_id}")
def stock_tienda(tienda_id: str):
    """Stock en estantería casi en tiempo real (sensores IoT) para 'disponible en tienda'."""
    return consultar("""SELECT producto_key, nombre, unidad_negocio, unidades, ts_evento
                        FROM `lumina_gold_rt.v_stock_estante_enriquecido` WHERE tienda_id = @t
                        ORDER BY unidades""",
                     [bigquery.ScalarQueryParameter("t", "STRING", tienda_id)], ttl=15)


@app.get("/plan-inventario")
def plan_inventario(unidad_negocio: Optional[str] = None, dias: int = Query(7, ge=1, le=30)):
    return consultar("""SELECT * FROM `lumina_gold.plan_inventario_diario`
                        WHERE (@u IS NULL OR unidad_negocio = @u)
                          AND fecha < DATE_ADD(CURRENT_DATE(), INTERVAL @d DAY)
                        ORDER BY unidad_negocio, fecha""",
                     [bigquery.ScalarQueryParameter("u", "STRING", unidad_negocio),
                      bigquery.ScalarQueryParameter("d", "INT64", dias)], ttl=3600)


@app.get("/tiempo-real/metricas")
def metricas(minutos: int = Query(15, ge=1, le=1440)):
    return consultar("""SELECT * FROM `lumina_gold_rt.metricas_minuto`
                        WHERE ventana_inicio >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @m MINUTE)
                        ORDER BY ventana_inicio DESC, region_logistica""",
                     [bigquery.ScalarQueryParameter("m", "INT64", minutos)], ttl=10)


@app.get("/tiempo-real/alertas")
def alertas(limite: int = Query(50, ge=1, le=500), severidad: Optional[str] = None):
    return consultar("""SELECT * FROM `lumina_gold_rt.alertas`
                        WHERE DATE(ts) >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
                          AND (@s IS NULL OR severidad = @s)
                        ORDER BY ts DESC LIMIT @l""",
                     [bigquery.ScalarQueryParameter("l", "INT64", limite),
                      bigquery.ScalarQueryParameter("s", "STRING", severidad)], ttl=10)
