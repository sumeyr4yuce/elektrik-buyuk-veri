"""Öğrenci 4 — ortak ayarlar."""
from __future__ import annotations

import os
import sys
from pathlib import Path

from src.common.config import ROOT

# Spark'ın Python işçileri sürücüyle AYNI Python'u kullanmalı; yoksa Mac'te sistemdeki
# python3 (3.14) açılır ve PYTHON_VERSION_MISMATCH hatası alınır.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

# Öğrenci 3'ün tabloları (Drive: ogrenci3_cikti/agg → yerelde data/ogrenci3_cikti/agg)
AGG_DIR = Path(os.environ.get("EBV_AGG_DIR", ROOT / "data" / "ogrenci3_cikti" / "agg"))
OUT_DIR = ROOT / "outputs" / "ogrenci4"

TRAIN_START = "2012-05-25"   # Öğrenci 1'in "dengeli panel" başlangıcı
TEST_START = "2013-09-01"    # son 6 ay test (bir kış dahil)

EXCLUDE_METERS = ["MAC000037"]   # Öğrenci 2 §6: okumalarının %97'si sıfır (Öğrenci 3 de çıkardı)
LONDON_TZ = "Europe/London"      # veri GMT; insan davranışı yerel saate (yaz saati dahil) göre


def read_table(spark, name: str, agg_dir=None):
    """Öğrenci 3'ün bir aggregation tablosunu okur (ör. 'meter_hourly')."""
    path = Path(agg_dir or AGG_DIR) / f"{name}.parquet"
    if not path.exists():
        raise FileNotFoundError(f"{path} yok: Drive'daki ogrenci3_cikti/agg klasörünü data/ogrenci3_cikti/agg altına açın.")
    return spark.read.parquet(str(path))
