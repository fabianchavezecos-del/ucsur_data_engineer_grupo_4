# -*- coding: utf-8 -*-
"""
INGESTA BATCH: descarga UCI Online Retail y Olist (Kaggle), los normaliza a Parquet
(formato abierto) y los sube a la zona raw del data lake en Cloud Storage.

Uso (Terminal de JupyterLab o Cloud Shell):
  pip install -q pandas pyarrow openpyxl kagglehub google-cloud-storage
  python descargar_y_subir.py --bucket gs://<PROJECT_ID>-lumina-lake

Olist: si kagglehub pide credenciales, descarga el zip a mano desde
https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce , descomprímelo en
./datos/olist/ y vuelve a correr el script con --olist_dir ./datos/olist
"""
import argparse
import io
import os
import urllib.request
import zipfile
from datetime import date

import pandas as pd
from google.cloud import storage

UCI_URL = "https://archive.ics.uci.edu/static/public/352/online+retail.zip"
OLIST_ARCHIVOS = {
    "olist_customers_dataset.csv": "olist_customers",
    "olist_orders_dataset.csv": "olist_orders",
    "olist_order_items_dataset.csv": "olist_order_items",
    "olist_order_payments_dataset.csv": "olist_order_payments",
    "olist_order_reviews_dataset.csv": "olist_order_reviews",
    "olist_products_dataset.csv": "olist_products",
    "olist_sellers_dataset.csv": "olist_sellers",
    "olist_geolocation_dataset.csv": "olist_geolocation",
    "product_category_name_translation.csv": "olist_category_translation",
}


def a_parquet_y_subir(df, bucket, ruta):
    """Escribe el DataFrame como Parquet (timestamps en microsegundos) y lo sube a GCS."""
    buf = io.BytesIO()
    df.to_parquet(buf, index=False, coerce_timestamps="us", allow_truncated_timestamps=True)
    nombre_bucket = bucket.replace("gs://", "").strip("/")
    blob = storage.Client().bucket(nombre_bucket).blob(ruta)
    blob.upload_from_string(buf.getvalue(), content_type="application/octet-stream")
    print(f"  subido gs://{nombre_bucket}/{ruta}  ({len(df):,} filas)")


def ingesta_uci(bucket, hoy):
    print("UCI Online Retail: descargando...")
    with urllib.request.urlopen(UCI_URL, timeout=300) as r:
        z = zipfile.ZipFile(io.BytesIO(r.read()))
    xlsx = next(n for n in z.namelist() if n.lower().endswith(".xlsx"))
    df = pd.read_excel(z.open(xlsx), dtype={"InvoiceNo": str, "StockCode": str})
    df["CustomerID"] = df["CustomerID"].astype("Int64").astype(str).replace("<NA>", None)
    df["InvoiceDate"] = pd.to_datetime(df["InvoiceDate"]).dt.tz_localize("UTC")
    df["Description"] = df["Description"].astype(str)
    a_parquet_y_subir(df, bucket, f"raw/uci_online_retail/fecha_carga={hoy}/online_retail.parquet")


def ingesta_olist(bucket, hoy, olist_dir):
    if not olist_dir:
        print("Olist: descargando con kagglehub...")
        import kagglehub
        olist_dir = kagglehub.dataset_download("olistbr/brazilian-ecommerce")
    print(f"Olist: leyendo {olist_dir}")
    for archivo, tabla in OLIST_ARCHIVOS.items():
        ruta = os.path.join(olist_dir, archivo)
        if not os.path.exists(ruta):
            print(f"  FALTA {archivo}, se omite")
            continue
        df = pd.read_csv(ruta, encoding="utf-8-sig")  # utf-8-sig quita el BOM del encabezado
        for c in df.columns:
            if c.endswith(("_date", "_timestamp", "_at")):
                # Se guardan como UTC para que BigQuery los cargue como TIMESTAMP
                df[c] = pd.to_datetime(df[c], errors="coerce").dt.tz_localize("UTC")
        for c in ("customer_zip_code_prefix", "seller_zip_code_prefix", "geolocation_zip_code_prefix"):
            if c in df.columns:
                df[c] = df[c].astype(str).str.zfill(5)
        a_parquet_y_subir(df, bucket, f"raw/olist/{tabla}/fecha_carga={hoy}/{tabla}.parquet")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--olist_dir", default=None)
    ap.add_argument("--solo", choices=["uci", "olist"], default=None)
    a = ap.parse_args()
    hoy = date.today().isoformat()
    if a.solo in (None, "uci"):
        ingesta_uci(a.bucket, hoy)
    if a.solo in (None, "olist"):
        ingesta_olist(a.bucket, hoy, a.olist_dir)
    print("Listo. Siguiente paso: bash ingesta/cargar_bronze.sh")
