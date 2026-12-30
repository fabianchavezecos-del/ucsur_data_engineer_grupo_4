# -*- coding: utf-8 -*-
"""
SIMULADOR de fuentes de tiempo real de Lumina Retail -> Pub/Sub
  click            : clics de la App / web (view, cart, purchase)        [Apps]
  stock_estante    : sensores de estanterías inteligentes                [IoT]
  gps_repartidor   : GPS de motos/repartidores                           [IoT]
  telemetria_frio  : cámaras frigoríficas (temp, consumo, vibración)     [IoT - PdM]
Los producto_key / cliente_key usan los mismos ids de thelook ('TL-...') para
poder cruzar el streaming con la capa silver (batch).

Uso:
  pip install -q google-cloud-pubsub
  python simulador_eventos.py --project $PROJECT_ID --topic lumina-eventos --eps 20 --minutos 10
  # Simular Cyber Monday (x10 de tráfico):
  python simulador_eventos.py --project $PROJECT_ID --topic lumina-eventos --eps 20 --minutos 5 --pico
"""
import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

from google.cloud import pubsub_v1

REGIONES = ["R1-Norteamérica", "R2-Brasil São Paulo", "R3-Brasil Sudeste", "R4-Brasil Sur, Norte y Nordeste",
            "R5-Latam", "R6-Reino Unido e Irlanda", "R7-Europa continental", "R8-Asia-Pacífico y otros"]
TIENDAS = {f"T{n:02d}": REGIONES[(n - 1) % 8] for n in range(1, 41)}          # 40 tiendas, 5 por región
CAMARAS = {f"CF-{t}-{k}": t for t in TIENDAS for k in (1, 2)}                  # 2 cámaras por tienda
REPARTIDORES = [f"MOTO-{n:03d}" for n in range(1, 121)]
CENTRO = {r: (random.uniform(-30, 50), random.uniform(-120, 120)) for r in REGIONES}
stock = {}           # estado simulado del stock en estantería
falla = set(random.sample(list(CAMARAS), 3))   # 3 cámaras que se van degradando (para PdM)


def ahora():
    return datetime.now(timezone.utc)


def ev_click():
    t = random.choice(list(TIENDAS))
    accion = random.choices(["view", "cart", "purchase"], weights=[80, 15, 5])[0]
    precio = round(random.lognormvariate(3.5, 0.7), 2)
    return {"tipo": "click", "accion": accion, "tienda_id": t, "region_logistica": TIENDAS[t],
            "cliente_key": f"TL-{random.randint(1, 100000)}", "producto_key": f"TL-{random.randint(1, 29000)}",
            "canal": random.choice(["app", "app", "web"]), "session_id": uuid.uuid4().hex[:12],
            "monto_usd": precio if accion == "purchase" else None}


def ev_stock():
    t = random.choice(list(TIENDAS))
    p = f"TL-{random.randint(1, 300)}"          # 300 productos de alta rotación
    k = (t, p)
    stock[k] = max(0, stock.get(k, random.randint(5, 40)) - random.randint(0, 3))
    if stock[k] == 0 and random.random() < 0.3:
        stock[k] = random.randint(20, 40)       # reposición
    return {"tipo": "stock_estante", "tienda_id": t, "region_logistica": TIENDAS[t], "producto_key": p,
            "unidades": stock[k], "umbral_minimo": 5}


def ev_gps():
    m = random.choice(REPARTIDORES)
    r = REGIONES[hash(m) % 8]
    lat0, lon0 = CENTRO[r]
    return {"tipo": "gps_repartidor", "repartidor_id": m, "region_logistica": r,
            "lat": round(lat0 + random.gauss(0, 0.05), 6), "lon": round(lon0 + random.gauss(0, 0.05), 6),
            "velocidad_kmh": round(max(0, random.gauss(28, 10)), 1), "pedido_id": f"PED-{random.randint(1, 99999)}"}


def ev_frio(t0):
    c = random.choice(list(CAMARAS))
    deriva = (time.time() - t0) / 60 * 0.4 if c in falla else 0      # +0.4 °C por minuto si falla
    temp = round(random.gauss(3.0, 0.4) + deriva + (6 if random.random() < 0.005 else 0), 2)
    return {"tipo": "telemetria_frio", "sensor_id": c, "tienda_id": CAMARAS[c], "region_logistica": TIENDAS[CAMARAS[c]],
            "temperatura_c": temp, "humedad_pct": round(random.gauss(85, 3), 1),
            "consumo_kw": round(random.gauss(2.2, 0.15) + deriva * 0.1, 3),
            "vibracion_mm_s": round(random.gauss(1.5, 0.2) + deriva * 0.3, 3),
            "puerta_abierta": random.random() < 0.03}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--project", required=True)
    ap.add_argument("--topic", default="lumina-eventos")
    ap.add_argument("--eps", type=float, default=20, help="eventos por segundo")
    ap.add_argument("--minutos", type=float, default=10)
    ap.add_argument("--pico", action="store_true", help="multiplica el tráfico x10 (Cyber Monday)")
    a = ap.parse_args()

    pub = pubsub_v1.PublisherClient(batch_settings=pubsub_v1.types.BatchSettings(max_messages=500, max_latency=0.05))
    ruta = pub.topic_path(a.project, a.topic)
    eps = a.eps * (10 if a.pico else 1)
    fin = time.time() + a.minutos * 60
    t0, n = time.time(), 0
    print(f"Publicando ~{eps:.0f} eventos/s en {ruta} durante {a.minutos} min. Ctrl+C para parar.")
    try:
        while time.time() < fin:
            inicio = time.time()
            for _ in range(max(1, int(eps))):
                f = random.choices([ev_click, ev_stock, ev_gps, "frio"], weights=[50, 20, 20, 10])[0]
                ev = ev_frio(t0) if f == "frio" else f()
                ts = ahora()
                ev["event_id"] = uuid.uuid4().hex
                ev["ts"] = ts.isoformat()
                # atributo 'ts' (epoch ms) = tiempo de evento para las ventanas de Beam
                pub.publish(ruta, json.dumps(ev).encode("utf-8"), ts=str(int(ts.timestamp() * 1000)), tipo=ev["tipo"])
                n += 1
                if random.random() < 0.001:     # 0,1% de mensajes corruptos para probar la dead-letter
                    pub.publish(ruta, b"{json roto", ts=str(int(ts.timestamp() * 1000)), tipo="corrupto")
            time.sleep(max(0, 1 - (time.time() - inicio)))
            if n % (int(eps) * 10 or 1) < int(eps):
                print(f"  {n:,} eventos publicados")
    except KeyboardInterrupt:
        pass
    print(f"Total publicado: {n:,}")


if __name__ == "__main__":
    main()
