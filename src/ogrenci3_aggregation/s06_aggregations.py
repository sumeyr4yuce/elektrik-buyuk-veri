"""
Öğrenci 3 — Spark ile saatlik / günlük / haftalık / abone bazlı tüketim aggregation'ları.

Girdi : Öğrenci 2'nin temiz verisi (clean/readings_clean.parquet). Değer kolonu `kwh_clean`,
        filtre `use_for_model = true`. Temiz veri verilmezse Öğrenci 1'in canonical verisi
        okunur; o durumda tekrarlar atılır ve `kwh` kullanılır (yalnızca deneme için).
Çıktı : <out>/agg/*.parquet        aggregation tabloları (Öğrenci 4-5 bunları okur)
        <out>/csv/*.csv            küçük tabloların CSV kopyası (dashboard için)
        <out>/metrics/s06_aggregations.json
        <out>/docs/figures/ogr3_*.png

Aggregation seviyeleri
----------------------
  meter_hourly   abone × saat      : 2 yarım saatin toplamı (kWh/saat = o saatteki ortalama kW)
  meter_daily    abone × gün       : 48 dilimin toplamı, günün en yüksek yarım saati ve pik saati
  meter_weekly   abone × hafta     : günlük toplamların toplamı (hafta Pazartesi başlar)
  system_hourly  saat              : tüm abonelerin toplamı, aktif abone sayısı, abone başı ortalama
  system_daily   gün               : günlük toplam, sistem pik saati ve pik yükü, yük faktörü
  system_weekly  hafta             : haftalık toplam ve abone başı ortalama
  meter_profile  abone (1 satır)   : ortalama/maks. günlük tüketim, tipik pik saati, oranlar, 24 saatlik profil
  group_summary  ACORN grubu × mevsim × gün tipi (ROLLUP)

Neden "tam gün / tam saat" ayrımı?
  Öğrenci 2 uzun boşlukları doldurmadı (kwh_clean = NULL) ve use_for_model bu dilimleri dışarıda bırakır.
  Eksik dilimli bir günün toplamı olduğundan düşük çıkar. Bu yüzden her tabloda dilim sayısı (n_slots)
  tutulur; ortalama ve pik hesapları yalnızca TAM gün (48 dilim) ve TAM saat (2 dilim) üzerinden yapılır.
  Toplam (sum) değerleri ise tüm dilimleri içerir; böylece seviyeler arası tutarlılık kontrol edilebilir.

Neden abone başı ortalama?
  Aktif abone sayısı zamanla değişiyor (Öğrenci 1, §3). Sistem toplamı abone sayısıyla birlikte arttığı için
  zamanlar arası karşılaştırmada abone başı ortalama (kwh_per_meter) kullanılmalı.

Çalıştırma:
    python -m src.ogrenci3_aggregation.s06_aggregations \
        --input /content/drive/MyDrive/ogrenci2_cikti/clean/readings_clean.parquet --out outputs/ogrenci3
    python -m src.ogrenci3_aggregation.s06_aggregations --input data/processed/readings.parquet --out outputs/ogrenci3_ham
"""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from src.common.spark_session import get_spark  # UTC sabitlemesi bu import ile yapılır

import matplotlib  # noqa: E402

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from pyspark.sql import DataFrame, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from src.ogrenci1_veri_hazirlama import plot_style  # noqa: E402

SLOTS_PER_DAY = 48
SLOTS_PER_HOUR = 2
EXCLUDE_METERS = ["MAC000037"]  # Öğrenci 2 §6: okumalarının %97'si kesintisiz sıfır
STABLE_PANEL_SHARE = 0.9    # Öğrenci 1 ile aynı tanım
SEASON_TR = {"winter": "Kış", "spring": "İlkbahar", "summer": "Yaz", "autumn": "Sonbahar"}


class Timer:
    """Adım sürelerini ölçer ve ekrana yazar."""

    def __init__(self):
        self.t: dict[str, float] = {}

    def __call__(self, name: str):
        timer = self

        class _C:
            def __enter__(self_):
                self_.s = time.perf_counter()

            def __exit__(self_, *a):
                timer.t[name] = round(time.perf_counter() - self_.s, 3)
                print(f"  [{name}] {timer.t[name]} sn")

        return _C()


def season_col(month_col="month"):
    m = F.col(month_col)
    return (F.when(m.isin(12, 1, 2), "winter").when(m.isin(3, 4, 5), "spring")
            .when(m.isin(6, 7, 8), "summer").otherwise("autumn"))


# ---------------------------------------------------------------------------
# 0) Girdi: tek tip yarım saatlik tablo
# ---------------------------------------------------------------------------
def to_base(df: DataFrame, exclude: list[str]) -> tuple[DataFrame, str]:
    """Temiz veya canonical tabloyu aggregation için tek tip yarım saatlik tabloya çevirir (eylem çalıştırmaz).

    Çıktı kolonları: meter_id, ts, kwh, is_imputed, acorn, acorn_grouped, tariff + takvim kolonları
    """
    if "kwh_clean" in df.columns:
        source = "clean"
        df = df.where(F.col("use_for_model")).select(
            "meter_id", "ts", F.col("kwh_clean").alias("kwh"),
            F.coalesce(F.col("is_imputed"), F.lit(False)).alias("is_imputed"),
            "acorn", "acorn_grouped", "tariff")
    else:
        # Temiz veri yoksa: tekrarları at, NULL'ları çıkar. Sonuçlar ham veriye dayanır, rapora yazılmamalı.
        source = "canonical"
        df = (df.where(F.col("kwh").isNotNull()).dropDuplicates(["meter_id", "ts"])
                .select("meter_id", "ts", "kwh", F.lit(False).alias("is_imputed"),
                        "acorn", "acorn_grouped", "tariff"))
    df = df.where(~F.col("meter_id").isin(exclude))
    # Takvim kolonları ts'den yeniden türetilir (iki girdide de aynı tanım olsun diye)
    df = (df.withColumn("date", F.to_date("ts"))
            .withColumn("hour_ts", F.date_trunc("hour", "ts"))
            .withColumn("week", F.to_date(F.date_trunc("week", "ts")))   # Pazartesi
            .withColumn("hod", F.hour("ts"))
            .withColumn("dow", ((F.dayofweek("ts") + 5) % 7) + 1)          # 1=Pzt … 7=Paz
            .withColumn("is_weekend", F.col("dow") >= 6)
            .withColumn("year", F.year("ts"))
            .withColumn("month", F.month("ts"))
            .withColumn("season", season_col()))
    return df, source


def load_base(spark, path: str, exclude: list[str], M: dict) -> DataFrame:
    raw = spark.read.parquet(path)
    base, source = to_base(raw, exclude)
    M["input"] = {"path": path, "source": source, "rows_in": raw.count(), "excluded_meters": exclude}
    return base


def meter_meta(base: DataFrame) -> DataFrame:
    return base.select("meter_id", "tariff", "acorn", "acorn_grouped").dropDuplicates(["meter_id"])


# ---------------------------------------------------------------------------
# 1) Abone düzeyi: saatlik / günlük / haftalık
# ---------------------------------------------------------------------------
def agg_meter_hourly(base: DataFrame) -> DataFrame:
    return (base.groupBy("meter_id", "hour_ts")
            .agg(F.sum("kwh").alias("kwh"),
                 F.count("*").alias("n_slots"),
                 F.max(F.col("is_imputed").cast("int")).cast("boolean").alias("has_imputed"))
            .withColumn("complete", F.col("n_slots") == SLOTS_PER_HOUR)
            .withColumn("date", F.to_date("hour_ts"))
            .withColumn("hod", F.hour("hour_ts"))
            .withColumn("dow", ((F.dayofweek("hour_ts") + 5) % 7) + 1)
            .withColumn("is_weekend", F.col("dow") >= 6)
            .withColumn("year", F.year("hour_ts"))
            .withColumn("month", F.month("hour_ts")))


def agg_meter_daily(base: DataFrame) -> DataFrame:
    """Günlük toplam + günün en yüksek yarım saati ve o anın saati (max_by)."""
    return (base.groupBy("meter_id", "date")
            .agg(F.sum("kwh").alias("kwh"),
                 F.count("*").alias("n_slots"),
                 F.max("kwh").alias("max_hh_kwh"),
                 F.max_by("hod", "kwh").alias("peak_hour"),
                 F.sum(F.col("is_imputed").cast("int")).alias("n_imputed"))
            .withColumn("complete", F.col("n_slots") == SLOTS_PER_DAY)
            .withColumn("dow", ((F.dayofweek("date") + 5) % 7) + 1)
            .withColumn("is_weekend", F.col("dow") >= 6)
            .withColumn("week", F.to_date(F.date_trunc("week", "date")))
            .withColumn("year", F.year("date"))
            .withColumn("month", F.month("date"))
            .withColumn("season", season_col()))


def agg_meter_weekly(daily: DataFrame) -> DataFrame:
    """Haftalık toplam (tüm günler) ve tam günlerden normalize edilmiş haftalık tüketim (ort. × 7)."""
    return (daily.groupBy("meter_id", "week")
            .agg(F.sum("kwh").alias("kwh"),
                 F.count("*").alias("n_days"),
                 F.sum(F.col("complete").cast("int")).alias("n_complete_days"),
                 F.avg(F.when(F.col("complete"), F.col("kwh"))).alias("avg_daily_kwh"))
            .withColumn("kwh_week_norm", F.col("avg_daily_kwh") * 7)
            .withColumn("complete", F.col("n_complete_days") == 7))


# ---------------------------------------------------------------------------
# 2) Sistem düzeyi (tüm aboneler)
# ---------------------------------------------------------------------------
def agg_system_hourly(hourly: DataFrame) -> DataFrame:
    """Yalnızca tam saatler: eksik dilimli bir abone o saatin toplamını düşürmesin."""
    return (hourly.where("complete").groupBy("hour_ts")
            .agg(F.sum("kwh").alias("total_kwh"),
                 F.count("*").alias("active_meters"),
                 F.avg("kwh").alias("kwh_per_meter"))
            .withColumn("date", F.to_date("hour_ts"))
            .withColumn("hod", F.hour("hour_ts"))
            .withColumn("dow", ((F.dayofweek("hour_ts") + 5) % 7) + 1)
            .withColumn("is_weekend", F.col("dow") >= 6)
            .withColumn("month", F.month("hour_ts"))
            .withColumn("season", season_col()))


def agg_system_daily(daily: DataFrame, sys_hourly: DataFrame) -> DataFrame:
    """Günlük sistem tüketimi + o günün pik saati (window ile sıralama) + yük faktörü."""
    d = (daily.where("complete").groupBy("date")
         .agg(F.sum("kwh").alias("total_kwh"),
              F.count("*").alias("active_meters"),
              F.avg("kwh").alias("kwh_per_meter"),
              F.expr("percentile_approx(kwh, 0.5)").alias("median_kwh_per_meter")))
    # Her günün en yüksek abone-başı saatlik yükü: window + row_number
    w = Window.partitionBy("date").orderBy(F.desc("kwh_per_meter"))
    peak = (sys_hourly.withColumn("rk", F.row_number().over(w)).where("rk = 1")
            .select("date", F.col("hod").alias("peak_hour"),
                    F.col("kwh_per_meter").alias("peak_kwh_per_meter"),
                    F.col("total_kwh").alias("peak_total_kwh")))
    lf = sys_hourly.groupBy("date").agg(F.avg("kwh_per_meter").alias("mean_hourly_kwh_per_meter"),
                                        F.count("*").alias("n_hours"))
    return (d.join(peak, "date", "left").join(lf, "date", "left")
            # Yük faktörü = ortalama yük / pik yük (1'e yakın = düz profil, küçük = sivri pik)
            .withColumn("load_factor", F.col("mean_hourly_kwh_per_meter") / F.col("peak_kwh_per_meter"))
            # Dengeli panel (Öğrenci 1 §3): aktif abone sayısı zirvenin %90'ı ve üstünde olan günler.
            # Az abonenin aktif olduğu ilk aylarda abone başı ortalama oynak; pik karşılaştırmaları bu günlerle yapılmalı.
            .withColumn("stable_panel",
                        F.col("active_meters") >= STABLE_PANEL_SHARE * F.max("active_meters").over(Window.partitionBy()))
            .withColumn("dow", ((F.dayofweek("date") + 5) % 7) + 1)
            .withColumn("is_weekend", F.col("dow") >= 6)
            .withColumn("week", F.to_date(F.date_trunc("week", "date")))
            .withColumn("month", F.month("date"))
            .withColumn("season", season_col()))


def agg_system_weekly(sys_daily: DataFrame) -> DataFrame:
    return (sys_daily.groupBy("week")
            .agg(F.sum("total_kwh").alias("total_kwh"),
                 F.count("*").alias("n_days"),
                 F.avg("active_meters").alias("avg_active_meters"),
                 F.avg("kwh_per_meter").alias("avg_daily_kwh_per_meter"),
                 F.max("peak_kwh_per_meter").alias("max_peak_kwh_per_meter"),
                 F.min(F.col("stable_panel").cast("int")).alias("_stable"))
            .withColumn("kwh_week_per_meter", F.col("avg_daily_kwh_per_meter") * 7)
            .withColumn("complete", F.col("n_days") == 7)
            # Haftanın tüm günleri dengeli panelde mi (system_daily.stable_panel)
            .withColumn("stable_panel", (F.col("_stable") == 1) & F.col("complete"))
            .drop("_stable"))


# ---------------------------------------------------------------------------
# 3) Abone bazlı profil (Öğrenci 4'ün sınıflandırma / kümeleme girdisi)
# ---------------------------------------------------------------------------
def agg_meter_profile(base: DataFrame, hourly: DataFrame, daily: DataFrame, meta: DataFrame) -> DataFrame:
    dc = daily.where("complete")
    stats = dc.groupBy("meter_id").agg(
        F.count("*").alias("n_complete_days"),
        F.min("date").alias("first_date"),
        F.max("date").alias("last_date"),
        F.avg("kwh").alias("mean_daily_kwh"),
        F.stddev("kwh").alias("std_daily_kwh"),
        F.max("kwh").alias("max_daily_kwh"),
        F.expr("percentile_approx(kwh, 0.95)").alias("p95_daily_kwh"),
        F.max("max_hh_kwh").alias("max_hh_kwh"),
        F.avg(F.when(F.col("is_weekend"), F.col("kwh"))).alias("_we"),
        F.avg(F.when(~F.col("is_weekend"), F.col("kwh"))).alias("_wd"),
        F.avg(F.when(F.col("season") == "winter", F.col("kwh"))).alias("_win"),
        F.avg(F.when(F.col("season") == "summer", F.col("kwh"))).alias("_sum"),
    )
    stats = (stats.withColumn("cv_daily", F.col("std_daily_kwh") / F.col("mean_daily_kwh"))
                  .withColumn("weekend_weekday_ratio", F.col("_we") / F.col("_wd"))
                  .withColumn("winter_summer_ratio", F.col("_win") / F.col("_sum"))
                  .drop("_we", "_wd", "_win", "_sum"))

    # Tipik pik saati: abonenin günlük pik saatlerinin en sık görüleni (mod) — groupBy + window
    w = Window.partitionBy("meter_id").orderBy(F.desc("n"), "peak_hour")
    mode_peak = (dc.groupBy("meter_id", "peak_hour").agg(F.count("*").alias("n"))
                 .withColumn("rk", F.row_number().over(w)).where("rk = 1")
                 .select("meter_id", F.col("peak_hour").alias("typical_peak_hour"),
                         (F.col("n")).alias("_n_mode")))

    # 24 saatlik ortalama profil: pivot (satırdan kolona) ve paylara normalize etme
    hours = list(range(24))
    prof = (hourly.where("complete").groupBy("meter_id").pivot("hod", hours).agg(F.avg("kwh")))
    for h in hours:
        prof = prof.withColumnRenamed(str(h), f"h{h:02d}")
    hcols = [f"h{h:02d}" for h in hours]
    total = sum(F.coalesce(F.col(c), F.lit(0.0)) for c in hcols)
    prof = prof.select("meter_id", *[(F.col(c) / total).alias(f"share_{c}") for c in hcols],
                       F.greatest(*[F.col(c) for c in hcols]).alias("_max_h"),
                       (total / 24).alias("_mean_h"))
    prof = (prof.withColumn("load_factor", F.col("_mean_h") / F.col("_max_h"))
                .withColumn("night_share", sum(F.col(f"share_h{h:02d}") for h in range(0, 6)))
                .withColumn("evening_share", sum(F.col(f"share_h{h:02d}") for h in range(17, 22)))
                .drop("_max_h", "_mean_h"))

    imp = base.groupBy("meter_id").agg(F.avg(F.col("is_imputed").cast("double")).alias("imputed_share"))

    out = (meta.join(stats, "meter_id", "left").join(mode_peak, "meter_id", "left")
               .join(prof, "meter_id", "left").join(imp, "meter_id", "left"))
    return (out.withColumn("typical_peak_share", F.col("_n_mode") / F.col("n_complete_days"))
               .drop("_n_mode"))


def agg_group_summary(daily: DataFrame, meta: DataFrame) -> DataFrame:
    """ROLLUP: (grup, mevsim, gün tipi) → alt toplamlar dahil abone-gün ortalaması.

    NULL değerli satırlar alt toplamlardır (ör. acorn_grouped=Affluent, season=NULL → grubun tüm mevsimleri).
    """
    d = daily.where("complete").join(meta.select("meter_id", "acorn_grouped"), "meter_id")
    return (d.rollup("acorn_grouped", "season", "is_weekend")
            .agg(F.countDistinct("meter_id").alias("meters"),
                 F.count("*").alias("meter_days"),
                 F.avg("kwh").alias("mean_daily_kwh"),
                 F.avg("max_hh_kwh").alias("mean_max_hh_kwh"))
            .orderBy(F.col("acorn_grouped").asc_nulls_last(), F.col("season").asc_nulls_last(),
                     F.col("is_weekend").asc_nulls_last()))


# ---------------------------------------------------------------------------
# 4) Aynı aggregation'ın Spark SQL karşılığı (DataFrame API ile sonuç karşılaştırması)
# ---------------------------------------------------------------------------
SQL_METER_DAILY = """
SELECT meter_id, date,
       SUM(kwh)            AS kwh,
       COUNT(*)            AS n_slots,
       MAX(kwh)            AS max_hh_kwh,
       MAX_BY(hod, kwh)    AS peak_hour
FROM base
GROUP BY meter_id, date
"""


def check_sql_equivalence(spark, base: DataFrame, daily: DataFrame) -> dict:
    base.createOrReplaceTempView("base")
    # Not: iki yolun fiziksel planı ve süresi s06b_benchmark.py'de cache'siz karşılaştırılır
    sql_daily = spark.sql(SQL_METER_DAILY)
    a = daily.select("meter_id", "date", "kwh", "n_slots", "max_hh_kwh")
    b = sql_daily.select("meter_id", "date", "kwh", "n_slots", "max_hh_kwh")
    j = a.alias("a").join(b.alias("b"), ["meter_id", "date"], "full_outer")
    r = j.agg(F.count("*").alias("rows"),
              F.sum((F.col("a.kwh").isNull() | F.col("b.kwh").isNull()).cast("int")).alias("missing"),
              F.max(F.abs(F.col("a.kwh") - F.col("b.kwh"))).alias("max_abs_diff")).first()
    return {"rows": r.rows, "rows_missing_in_one_side": r.missing,
            "max_abs_diff_kwh": float(r.max_abs_diff or 0.0)}


# ---------------------------------------------------------------------------
# 5) Tutarlılık kontrolleri
# ---------------------------------------------------------------------------
def consistency(base, hourly, daily, weekly) -> dict:
    s = lambda df: float(df.agg(F.sum("kwh")).first()[0] or 0.0)  # noqa: E731
    t = {"halfhour": s(base), "hourly": s(hourly), "daily": s(daily), "weekly": s(weekly)}
    ref = t["halfhour"]
    t["max_rel_diff"] = max(abs(v - ref) / ref for v in t.values()) if ref else 0.0
    t["ok"] = t["max_rel_diff"] < 1e-9
    return t


# ---------------------------------------------------------------------------
# 6) Özet sayılar (rapor için)
# ---------------------------------------------------------------------------
def summarize(T: dict, M: dict) -> None:
    sh, sd, sw, mp = T["system_hourly"], T["system_daily"], T["system_weekly"], T["meter_profile"]
    md = T["meter_daily"]
    # Gün içi profil (abone başı, tam saatler)
    prof = sh.groupby(["is_weekend", "hod"])["kwh_per_meter"].mean().unstack(0)
    wd, we = prof[False], prof[True]
    M["profile"] = {
        "weekday_peak_hour": int(wd.idxmax()), "weekday_peak_kwh_per_meter": round(float(wd.max()), 4),
        "weekday_min_hour": int(wd.idxmin()), "weekend_peak_hour": int(we.idxmax()),
        "weekend_peak_kwh_per_meter": round(float(we.max()), 4),
        "peak_to_trough_weekday": round(float(wd.max() / wd.min()), 2),
    }
    seas = sh.groupby(["season", "hod"])["kwh_per_meter"].mean().unstack(0)
    M["profile"]["season_peak_hour"] = {s: int(seas[s].idxmax()) for s in seas.columns}
    M["profile"]["season_peak_kwh_per_meter"] = {s: round(float(seas[s].max()), 4) for s in seas.columns}

    st = sd[sd["stable_panel"]]

    def top10(x):
        return [{"date": str(r.date), "peak_hour": int(r.peak_hour),
                 "peak_kwh_per_meter": round(float(r.peak_kwh_per_meter), 4),
                 "daily_kwh_per_meter": round(float(r.kwh_per_meter), 3), "active_meters": int(r.active_meters)}
                for r in x.nlargest(10, "peak_kwh_per_meter").itertuples()]

    # Sistem günlük pik saati dağılımı
    ph = sd["peak_hour"].value_counts(normalize=True).sort_index()
    M["system_daily"] = {
        "days": int(len(sd)),
        "date_min": str(sd["date"].min()), "date_max": str(sd["date"].max()),
        "mean_daily_kwh_per_meter": round(float(sd["kwh_per_meter"].mean()), 3),
        "median_active_meters": float(sd["active_meters"].median()),
        "peak_hour_share": {int(k): round(float(v), 4) for k, v in ph.items()},
        "peak_hour_mode": int(ph.idxmax()),
        "peak_hour_share_17_21": round(float(ph[(ph.index >= 17) & (ph.index <= 21)].sum()), 4),
        "load_factor_mean": round(float(sd["load_factor"].mean()), 3),
        "load_factor_by_season": {s: round(float(v), 3) for s, v in sd.groupby("season")["load_factor"].mean().items()},
        "kwh_per_meter_by_season": {s: round(float(v), 3) for s, v in sd.groupby("season")["kwh_per_meter"].mean().items()},
        "weekend_over_weekday": round(float(sd[sd.is_weekend].kwh_per_meter.mean() / sd[~sd.is_weekend].kwh_per_meter.mean()), 3),
        "stable_panel_from": str(st["date"].min()), "stable_panel_to": str(st["date"].max()),
        "stable_panel_days": int(len(st)),
        # En yüksek pikli günler: yalnızca dengeli panel (az abonede ortalama yanıltıcı biçimde yüksek çıkabiliyor)
        "top10_peak_days_stable": top10(st),
        "top10_peak_days_all": top10(sd),
        "corr_daily_kwh_vs_peak": round(float(np.corrcoef(sd["kwh_per_meter"], sd["peak_kwh_per_meter"])[0, 1]), 3),
    }
    sws = sw[sw["stable_panel"]]
    M["system_weekly"] = {
        "weeks": int(len(sw)), "complete_weeks": int(sw["complete"].sum()), "stable_weeks": int(len(sws)),
        # En yüksek / en düşük hafta yalnızca dengeli panel haftalarından (günlük pikle aynı gerekçe)
        "max_week_stable": str(sws.loc[sws.kwh_week_per_meter.idxmax(), "week"]),
        "min_week_stable": str(sws.loc[sws.kwh_week_per_meter.idxmin(), "week"]),
        "max_over_min_stable": round(float(sws.kwh_week_per_meter.max() / sws.kwh_week_per_meter.min()), 2),
    }
    # ACORN gruplarının haftalık sıralaması (Affluent > Comfortable > Adversity) kaç haftada korunuyor?
    mw = T["meter_weekly_acorn"]
    wide = mw.pivot(index="week", columns="acorn_grouped", values="kwh_week_norm")
    need = [g for g in ("Affluent", "Comfortable", "Adversity") if g in wide.columns]
    if len(need) == 3:
        wide = wide.dropna(subset=need)
        stable_weeks = set(pd.to_datetime(sws["week"]).dt.date)
        ws = wide[[w in stable_weeks for w in pd.to_datetime(wide.index).date]]
        order = lambda x: ((x.Affluent > x.Comfortable) & (x.Comfortable > x.Adversity))  # noqa: E731
        M["system_weekly"]["acorn_order_share_all"] = round(float(order(wide).mean()), 3)
        M["system_weekly"]["acorn_order_share_stable"] = round(float(order(ws).mean()), 3) if len(ws) else None
        M["system_weekly"]["affluent_top_share_stable"] = round(float(
            ((ws.Affluent > ws.Comfortable) & (ws.Affluent > ws.Adversity)).mean()), 3) if len(ws) else None
    q = mp["mean_daily_kwh"].quantile([0.05, 0.25, 0.5, 0.75, 0.95])
    M["meter_profile"] = {
        "meters": int(len(mp)),
        "mean_daily_kwh_quantiles": {str(k): round(float(v), 2) for k, v in q.items()},
        "max_over_min_mean_daily": round(float(mp.mean_daily_kwh.max() / mp.mean_daily_kwh.min()), 1),
        "typical_peak_hour_counts": {int(k): int(v) for k, v in mp["typical_peak_hour"].value_counts().sort_index().items()},
        "weekend_weekday_ratio_median": round(float(mp.weekend_weekday_ratio.median()), 3),
        "winter_summer_ratio_median": round(float(mp.winter_summer_ratio.median()), 3),
        "load_factor_median": round(float(mp.load_factor.median()), 3),
        "evening_share_median": round(float(mp.evening_share.median()), 3),
        "night_share_median": round(float(mp.night_share.median()), 3),
        "by_acorn_grouped": {
            str(g): {"meters": int(len(x)), "mean_daily_kwh": round(float(x.mean_daily_kwh.mean()), 2)}
            for g, x in mp.groupby("acorn_grouped")
        },
    }
    M["daily_completeness"] = {
        "meter_days": int(len(md)), "complete_share": round(float(md["complete"].mean()), 4),
    }


# ---------------------------------------------------------------------------
# 7) Grafikler
# ---------------------------------------------------------------------------
def figures(T: dict, fig_dir: Path) -> dict:
    plot_style.apply()
    C = plot_style.SERIES
    fig_dir.mkdir(parents=True, exist_ok=True)
    out = {}
    sd, sh, sw, mp, mw = T["system_daily"], T["system_hourly"], T["system_weekly"], T["meter_profile"], T["meter_weekly_acorn"]

    # 1) Sistem toplamı vs abone başı ortalama
    sd = sd.sort_values("date")
    fig, ax = plt.subplots(2, 1, figsize=(10, 6), sharex=True)
    ax[0].plot(sd["date"], sd["total_kwh"] / 1000, color=C[0], lw=1)
    ax[0].set_ylabel("Toplam (MWh/gün)")
    ax0b = ax[0].twinx()
    ax0b.plot(sd["date"], sd["active_meters"], color=C[1], lw=1.2)
    ax0b.set_ylabel("Aktif abone", color=C[1]); ax0b.grid(False); ax0b.spines["right"].set_visible(True)
    ax[0].set_title("Sistem toplamı abone sayısıyla birlikte değişir")
    ax[1].plot(sd["date"], sd["kwh_per_meter"], color=C[0], lw=0.8, alpha=0.5, label="günlük")
    ax[1].plot(sd["date"], sd["kwh_per_meter"].rolling(7, center=True).mean(), color=C[0], lw=2, label="7 günlük ort.")
    if sd["stable_panel"].any():
        first_stable = sd.loc[sd["stable_panel"], "date"].min()
        for a_ in ax:
            a_.axvspan(sd["date"].min(), first_stable, color=plot_style.GRID, alpha=0.7, lw=0,
                       label="az abone (dengesiz panel)" if a_ is ax[1] else None)
    ax[1].set_ylabel("kWh / abone / gün"); ax[1].legend(loc="upper right")
    ax[1].set_title("Abone başı günlük tüketim (karşılaştırılabilir ölçü)")
    fig.tight_layout(); p = fig_dir / "ogr3_sistem_gunluk.png"; fig.savefig(p); plt.close(fig); out["sistem_gunluk"] = p.name

    # 2) Mevsime göre gün içi profil (saatlik aggregation)
    fig, ax = plt.subplots(figsize=(9, 4))
    for i, s in enumerate(["winter", "spring", "summer", "autumn"]):
        x = sh[sh.season == s].groupby("hod")["kwh_per_meter"].mean()
        if len(x):
            ax.plot(x.index, x.values, color=C[i], label=SEASON_TR[s])
    ax.set_xticks(range(0, 24, 2)); ax.set_xlabel("Saat (GMT)"); ax.set_ylabel("kWh / abone / saat")
    ax.set_title("Saatlik aggregation: mevsime göre gün içi yük profili"); ax.legend(ncol=4)
    fig.tight_layout(); p = fig_dir / "ogr3_saatlik_mevsim.png"; fig.savefig(p); plt.close(fig); out["saatlik_mevsim"] = p.name

    # 3) Sistem günlük pik saatinin dağılımı (mevsime göre)
    fig, ax = plt.subplots(figsize=(9, 4))
    tab = sd.groupby(["peak_hour", "season"]).size().unstack(fill_value=0).reindex(range(24), fill_value=0)
    bottom = np.zeros(24)
    for i, s in enumerate(["winter", "spring", "summer", "autumn"]):
        if s in tab:
            ax.bar(tab.index, tab[s].values, bottom=bottom, color=C[i], label=SEASON_TR[s], width=0.8)
            bottom += tab[s].values
    ax.set_xticks(range(0, 24, 2)); ax.set_xlabel("Günün pik saati (GMT)"); ax.set_ylabel("Gün sayısı")
    ax.set_title("Her günün sistem pik saati"); ax.legend(ncol=4)
    fig.tight_layout(); p = fig_dir / "ogr3_pik_saati.png"; fig.savefig(p); plt.close(fig); out["pik_saati"] = p.name

    # 4) Haftalık aggregation: ACORN grubuna göre abone başı haftalık tüketim
    fig, ax = plt.subplots(figsize=(10, 4))
    groups = [g for g in ["Affluent", "Comfortable", "Adversity"] if g in set(mw.acorn_grouped)]
    for i, g in enumerate(groups):
        x = mw[mw.acorn_grouped == g].sort_values("week")
        ax.plot(x["week"], x["kwh_week_norm"], color=C[i], label=f"{g} ({int(x.meters.median())} abone)")
    ax.set_ylabel("kWh / abone / hafta"); ax.set_title("Haftalık aggregation: ACORN grubuna göre"); ax.legend()
    fig.tight_layout(); p = fig_dir / "ogr3_haftalik_acorn.png"; fig.savefig(p); plt.close(fig); out["haftalik_acorn"] = p.name

    # 5) Abone bazlı: ortalama günlük tüketim dağılımı ve tipik pik saati
    fig, ax = plt.subplots(1, 2, figsize=(11, 4))
    ax[0].hist(mp["mean_daily_kwh"].dropna(), bins=30, color=C[0])
    ax[0].axvline(mp["mean_daily_kwh"].median(), color=plot_style.INK, ls="--", lw=1)
    ax[0].set_xlabel("Ortalama günlük tüketim (kWh)"); ax[0].set_ylabel("Abone sayısı")
    ax[0].set_title("Abonelerin ortalama günlük tüketimi")
    vc = mp["typical_peak_hour"].value_counts().reindex(range(24), fill_value=0)
    ax[1].bar(vc.index, vc.values, color=C[1])
    ax[1].set_xticks(range(0, 24, 2)); ax[1].set_xlabel("Tipik pik saati (GMT)"); ax[1].set_ylabel("Abone sayısı")
    ax[1].set_title("Abonelerin en sık pik yaptığı saat")
    fig.tight_layout(); p = fig_dir / "ogr3_abone_profil.png"; fig.savefig(p); plt.close(fig); out["abone_profil"] = p.name
    return out


# ---------------------------------------------------------------------------
def write_table(df: DataFrame, path: Path, partition: list[str] | None = None) -> None:
    w = df.write.mode("overwrite")
    if partition:
        w = df.repartition(*partition).write.mode("overwrite").partitionBy(*partition)
    w.parquet(str(path))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True,
                    help="Öğrenci 2'nin clean/readings_clean.parquet yolu (veya canonical readings.parquet)")
    ap.add_argument("--out", default="outputs/ogrenci3", help="Çıktı klasörü (Drive'daki ortak veri DEĞİL)")
    ap.add_argument("--exclude", nargs="*", default=EXCLUDE_METERS)
    ap.add_argument("--no-write", action="store_true", help="Parquet tablolarını yazma (hızlı deneme)")
    a = ap.parse_args()

    out = Path(a.out)
    inp = Path(a.input).resolve()
    if out.resolve() == inp or inp in out.resolve().parents:
        raise SystemExit("Çıktı klasörü girdi verisinin içinde olamaz; --out'u değiştirin.")
    for sub in ("agg", "csv", "metrics", "docs/figures"):
        (out / sub).mkdir(parents=True, exist_ok=True)

    spark = get_spark("ogrenci3-aggregation")
    M, T = {}, Timer()

    with T("0_load_cache"):
        base = load_base(spark, a.input, a.exclude, M).cache()
        M["input"]["rows_used"] = base.count()
        M["input"]["meters_used"] = base.select("meter_id").distinct().count()
    print(f"Girdi: {a.input} ({M['input']['source']}) → {M['input']['rows_used']:,} satır, "
          f"{M['input']['meters_used']} abone")
    meta = meter_meta(base).cache()

    with T("1_meter_hourly"):
        hourly = agg_meter_hourly(base).cache(); n_h = hourly.count()
    with T("2_meter_daily"):
        daily = agg_meter_daily(base).cache(); n_d = daily.count()
    with T("3_meter_weekly"):
        weekly = agg_meter_weekly(daily).cache(); n_w = weekly.count()
    with T("4_system_hourly"):
        sys_hourly = agg_system_hourly(hourly).cache(); n_sh = sys_hourly.count()
    with T("5_system_daily"):
        sys_daily = agg_system_daily(daily, sys_hourly).cache(); n_sd = sys_daily.count()
    with T("6_system_weekly"):
        sys_weekly = agg_system_weekly(sys_daily); n_sw = sys_weekly.count()
    with T("7_meter_profile"):
        profile = agg_meter_profile(base, hourly, daily, meta).cache(); n_p = profile.count()
    with T("8_group_rollup"):
        groups = agg_group_summary(daily, meta); n_g = groups.count()

    M["tables"] = {"meter_hourly": n_h, "meter_daily": n_d, "meter_weekly": n_w, "system_hourly": n_sh,
                   "system_daily": n_sd, "system_weekly": n_sw, "meter_profile": n_p, "group_summary": n_g}

    with T("9_checks"):
        M["consistency"] = consistency(base, hourly, daily, weekly)
        M["sql_vs_dataframe"] = check_sql_equivalence(spark, base, daily)
    print(f"  tutarlılık: {M['consistency']['ok']} | SQL=DataFrame: "
          f"fark={M['sql_vs_dataframe']['max_abs_diff_kwh']}")

    if not a.no_write:
        with T("10_write_parquet"):
            write_table(hourly, out / "agg" / "meter_hourly.parquet", ["year", "month"])
            write_table(daily, out / "agg" / "meter_daily.parquet", ["year"])
            write_table(weekly, out / "agg" / "meter_weekly.parquet")
            write_table(sys_hourly, out / "agg" / "system_hourly.parquet")
            write_table(sys_daily, out / "agg" / "system_daily.parquet")
            write_table(sys_weekly, out / "agg" / "system_weekly.parquet")
            write_table(profile, out / "agg" / "meter_profile.parquet")
            write_table(groups, out / "agg" / "group_summary.parquet")

    with T("11_to_pandas_figures"):
        mw_acorn = (weekly.where("complete").join(meta, "meter_id")
                    .groupBy("acorn_grouped", "week")
                    .agg(F.avg("kwh_week_norm").alias("kwh_week_norm"), F.count("*").alias("meters")))
        P = {
            "system_hourly": sys_hourly.toPandas(), "system_daily": sys_daily.toPandas(),
            "system_weekly": sys_weekly.toPandas(), "meter_profile": profile.toPandas(),
            "group_summary": groups.toPandas(), "meter_weekly_acorn": mw_acorn.toPandas(),
            "meter_daily": daily.select("complete").toPandas(),
        }
        for k in ("system_daily", "system_weekly", "meter_profile", "group_summary"):
            P[k].to_csv(out / "csv" / f"{k}.csv", index=False)
        summarize(P, M)
        M["figures"] = figures(P, out / "docs" / "figures")

    M["timings"] = T.t
    M["spark"] = {"version": spark.version, "master": spark.sparkContext.master,
                  "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions")}
    (out / "metrics" / "s06_aggregations.json").write_text(
        json.dumps(M, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    print(f"Bitti. Metrikler: {out/'metrics'/'s06_aggregations.json'} | Tablolar: {out/'agg'}")
    spark.stop()


if __name__ == "__main__":
    main()
