# -*- coding: utf-8 -*-
"""
PIPELINE DE STREAMING Lumina Retail (Apache Beam -> Dataflow)

  Pub/Sub (lumina-eventos-sub)
     |-- Parsear/validar ------------> BigQuery lumina_bronze_rt.eventos        (crudo, todos los eventos)
     |        \\-- inválidos ---------> BigQuery lumina_bronze_rt.eventos_error  (dead-letter)
     |-- Ventana fija 1 min ---------> BigQuery lumina_gold_rt.metricas_minuto  (KPIs tiempo real)
     \\-- Reglas de alerta ----------> BigQuery lumina_gold_rt.alertas + Pub/Sub lumina-alertas (push a la App)

Uso:
  python pipeline_streaming_lumina.py --project=$PROJECT_ID --region=$REGION \\
     --runner=DataflowRunner --temp_location=$BUCKET/temp --staging_location=$BUCKET/staging \\
     --job_name=lumina-streaming --streaming --enable_streaming_engine \\
     --max_num_workers=5 --autoscaling_algorithm=THROUGHPUT_BASED
"""
import argparse
import json
import logging
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.transforms import window

VALOR_POR_TIPO = {"click": "monto_usd", "stock_estante": "unidades",
                  "gps_repartidor": "velocidad_kmh", "telemetria_frio": "temperatura_c"}
DISPOSITIVO_POR_TIPO = {"stock_estante": "tienda_id", "gps_repartidor": "repartidor_id",
                        "telemetria_frio": "sensor_id", "click": "session_id"}


def _ahora():
    return datetime.now(timezone.utc).isoformat()


def _float(v):
    try:
        return None if v is None else float(v)
    except (TypeError, ValueError):
        return None


class Parsear(beam.DoFn):
    def process(self, msg):
        texto = msg.decode("utf-8", errors="replace")
        try:
            ev = json.loads(texto)
            tipo = ev["tipo"]
            if tipo not in VALOR_POR_TIPO:
                raise ValueError(f"tipo desconocido: {tipo}")
            tienda = ev.get("tienda_id")
            yield {
                "event_id": ev.get("event_id"), "tipo": tipo, "ts_evento": ev.get("ts"), "ts_ingesta": _ahora(),
                "tienda_id": tienda, "region_logistica": ev.get("region_logistica"),
                "cliente_key": ev.get("cliente_key"), "producto_key": ev.get("producto_key"),
                "dispositivo_id": ev.get(DISPOSITIVO_POR_TIPO[tipo]), "accion": ev.get("accion"),
                "valor": _float(ev.get(VALOR_POR_TIPO[tipo])),
                "payload": json.dumps(ev, ensure_ascii=False)[:20000],
            }
        except Exception as e:  # noqa: BLE001
            yield beam.pvalue.TaggedOutput("errores", {"ts_ingesta": _ahora(), "error": str(e)[:500],
                                                       "mensaje": texto[:5000]})


class Alertas(beam.DoFn):
    """Reglas de negocio de baja latencia (vertical 1 y 4)."""
    def process(self, f):
        p = json.loads(f["payload"])
        base = {"ts": f["ts_ingesta"], "tienda_id": f["tienda_id"], "dispositivo_id": f["dispositivo_id"],
                "producto_key": f["producto_key"], "valor": f["valor"]}
        if f["tipo"] == "stock_estante" and f["valor"] is not None and f["valor"] <= p.get("umbral_minimo", 5):
            yield {**base, "tipo_alerta": "QUIEBRE_STOCK", "severidad": "ALTA" if f["valor"] == 0 else "MEDIA",
                   "umbral": float(p.get("umbral_minimo", 5)),
                   "mensaje": f"Reponer {f['producto_key']} en {f['tienda_id']} (quedan {int(f['valor'])})"}
        elif f["tipo"] == "telemetria_frio" and f["valor"] is not None and f["valor"] > 8:
            yield {**base, "tipo_alerta": "CADENA_FRIO", "severidad": "CRITICA", "umbral": 8.0,
                   "mensaje": f"Cámara {f['dispositivo_id']} a {f['valor']} °C"}
        elif f["tipo"] == "telemetria_frio" and p.get("vibracion_mm_s", 0) > 4:
            yield {**base, "tipo_alerta": "MANTENIMIENTO_COMPRESOR", "severidad": "MEDIA", "umbral": 4.0,
                   "mensaje": f"Vibración alta en {f['dispositivo_id']}: {p['vibracion_mm_s']} mm/s"}


class ConVentana(beam.DoFn):
    def process(self, kv, w=beam.DoFn.WindowParam):
        (region, tipo), filas = kv
        filas = list(filas)
        vals = [x["valor"] for x in filas if x["valor"] is not None]
        compras = [x for x in filas if x["accion"] == "purchase"]
        yield {
            "ventana_inicio": w.start.to_utc_datetime().replace(tzinfo=timezone.utc).isoformat(),
            "ventana_fin": w.end.to_utc_datetime().replace(tzinfo=timezone.utc).isoformat(),
            "region_logistica": region, "tipo": tipo, "eventos": len(filas), "compras": len(compras),
            "ingresos_usd": round(sum(x["valor"] or 0 for x in compras), 2),
            "valor_promedio": round(sum(vals) / len(vals), 3) if vals else None,
        }


def run(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--project", required=True)
    ap.add_argument("--subscription", default="lumina-eventos-sub")
    ap.add_argument("--alert_topic", default="lumina-alertas")
    args, beam_args = ap.parse_known_args(argv)
    proj = args.project
    opts = PipelineOptions(beam_args, project=proj, save_main_session=True)
    opts.view_as(StandardOptions).streaming = True

    def bq(tabla):
        return beam.io.WriteToBigQuery(
            table=f"{proj}:{tabla}",
            create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,   # tablas creadas con 05_streaming_tablas.sql
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS)

    with beam.Pipeline(options=opts) as p:
        msgs = p | "LeerPubSub" >> beam.io.ReadFromPubSub(
            subscription=f"projects/{proj}/subscriptions/{args.subscription}", timestamp_attribute="ts")
        r = msgs | "Parsear" >> beam.ParDo(Parsear()).with_outputs("errores", main="ok")

        r.ok | "BronzeRT" >> bq("lumina_bronze_rt.eventos")
        r.errores | "DeadLetter" >> bq("lumina_bronze_rt.eventos_error")

        (r.ok
         | "Ventana1min" >> beam.WindowInto(window.FixedWindows(60), allowed_lateness=120)
         | "ClaveRegionTipo" >> beam.Map(lambda f: ((f["region_logistica"] or "SIN_REGION", f["tipo"]), f))
         | "Agrupar" >> beam.GroupByKey()
         | "KPIsMinuto" >> beam.ParDo(ConVentana())
         | "GoldRT" >> bq("lumina_gold_rt.metricas_minuto"))

        alertas = r.ok | "ReglasAlerta" >> beam.ParDo(Alertas())
        alertas | "AlertasBQ" >> bq("lumina_gold_rt.alertas")
        (alertas
         | "AJson" >> beam.Map(lambda a: json.dumps(a, ensure_ascii=False).encode("utf-8"))
         | "AlertasPubSub" >> beam.io.WriteToPubSub(topic=f"projects/{proj}/topics/{args.alert_topic}"))


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()
