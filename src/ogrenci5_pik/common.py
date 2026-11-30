"""Öğrenci 5 — ortak ayarlar ve girdiler."""
from __future__ import annotations

import os
import sys
from pathlib import Path

from src.common.config import METRICS_DIR, ROOT

# Spark işçileri sürücüyle aynı Python'u kullansın (Öğrenci 4'teki PYTHON_VERSION_MISMATCH notu)
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

# Öğrenci 3'ün tabloları (Drive: ogrenci3_cikti/agg). Öğrenci 4 ile aynı ortam değişkeni.
AGG_DIR = Path(os.environ.get("EBV_AGG_DIR", ROOT / "data" / "ogrenci3_cikti" / "agg"))
# Öğrenci 4'ün hane → küme tablosu (varsa). Yoksa küme merkezlerinden yeniden atanır.
CLUSTER_PATH = Path(os.environ.get("EBV_CLUSTER_PATH", ROOT / "outputs" / "ogrenci4" / "meter_cluster.parquet"))
CLUSTER_CENTERS_CSV = METRICS_DIR / "s07a_cluster_centers.csv"
OUT_DIR = ROOT / "outputs" / "ogrenci5"

PEAK_DAY_QUANTILE = 0.90   # günlük pik yükü bu yüzdeliğin üstündeyse "pik günü"
EXCLUDE_METERS = ["MAC000037"]


def read_table(spark, name: str, agg_dir=None):
    path = Path(agg_dir or AGG_DIR) / f"{name}.parquet"
    if not path.exists():
        raise FileNotFoundError(f"{path} yok: Drive'daki ogrenci3_cikti/agg klasörünü bu yola koyun "
                                f"ya da --agg ile yolunu verin.")
    return spark.read.parquet(str(path))
