"""
Öğrenci 5 (1/3) — Pik talep analizi: pik günleri ve pike kim katkı yapıyor?

Öğrenci 3 her günün pik saatini ve yükünü çıkardı, Öğrenci 4 ertesi günün pikini tahmin etti.
Bu script tekrar etmek yerine şu soruları cevaplar:

  A. Pik günleri neye benziyor?
     A1. "Pik günü" eşiği: günlük pik yükünün %90'lık dilimi. Pik günleri hangi ay / mevsim / gün tipinde?
     A2. Yük süresi eğrisi: yılın saatleri büyükten küçüğe sıralanınca en yüksek yük kaç saat sürüyor?
         (Şebeke kapasitesi en yüksek birkaç saate göre kurulur; bu saatler azsa pik "kısa ve sivri"dir.)
     A3. Pik / ortalama oranı, yük faktörü ve pik saatinin mevsime göre dağılımı.
     A4. Takvim ısı haritası: pikler takvimde kümeleniyor mu (soğuk dalgaları)?

  B. Pike kim katkı yapıyor?
     B1. Sistem pik saatinde hane gruplarının (Öğrenci 4'ün tüketim tipleri ve ACORN) enerji payı,
         grubun hane payıyla karşılaştırılır. Katkı endeksi > 1: grup pike nüfusundan fazla yük bindiriyor.
     B2. Eşzamanlılık katsayısı (coincidence factor): sistem piki / hanelerin kendi piklerinin toplamı.
         1'e yakın = herkes aynı anda pik yapıyor; küçük = hanelerin pikleri dağılıyor (çeşitlilik etkisi).
     B3. Her hanenin kendi pik saati, o günün sistem pik saatiyle ne sıklıkla çakışıyor?

Girdi (Öğrenci 3, Drive: ogrenci3_cikti/agg): system_daily, system_hourly, meter_hourly, meter_daily, meter_profile
Girdi (Öğrenci 4): outputs/ogrenci4/meter_cluster.parquet varsa o; yoksa metrics/s07a_cluster_centers.csv'deki
                   küme merkezlerine göre her hane en yakın merkeze atanır (Öğrenci 4 ile aynı profil tanımı).

Çıktı
  metrics/s08a_pik.json            özet sayılar + süreler
  metrics/s08a_gunluk_pik.csv      dengeli paneldeki her gün: pik, pik/ortalama, eşzamanlılık, pik günü bayrağı
  metrics/s08a_grup_katki.csv      grup × (tüm günler / pik günleri) katkı tablosu
  metrics/s08a_yuk_suresi.csv      yük süresi eğrisi (201 nokta)
  docs/figures/ogr5_*.png

Çalıştırma:
    python -m src.ogrenci5_pik.s08a_pik_analizi [--agg data/ogrenci3_cikti/agg]
"""
from __future__ import annotations

import argparse
import time

from src.common.spark_session import get_spark  # UTC sabitlemesi bu import ile yapılır
from src.common.config import FIG_DIR, METRICS_DIR
from src.common.utils import save_metrics
from src.ogrenci5_pik.common import (AGG_DIR, CLUSTER_CENTERS_CSV, CLUSTER_PATH, EXCLUDE_METERS,  # noqa: E402
                                     PEAK_DAY_QUANTILE, read_table)

import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from pyspark.sql import DataFrame, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from src.ogrenci1_veri_hazirlama import plot_style  # noqa: E402

SEASONS = ["winter", "spring", "summer", "autumn"]
SEASON_TR = {"winter": "Kış", "spring": "İlkbahar", "summer": "Yaz", "autumn": "Sonbahar"}
DOW_TR = ["Pzt", "Sal", "Çar", "Per", "Cum", "Cmt", "Paz"]


class Timer:
    def __init__(self, store: dict):
        self.store = store

    def __call__(self, name: str):
        timer = self

        class _T:
            def __enter__(self_):
                self_.t0 = time.perf_counter()

            def __exit__(self_, *a):
                timer.store[name] = round(time.perf_counter() - self_.t0, 3)
                print(f"  [{name}] {timer.store[name]} sn")
        return _T()


def r(x, n=4):
    return None if x is None or (isinstance(x, float) and np.isnan(x)) else round(float(x), n)


# ---------------------------------------------------------------------------
# Girdiler
# ---------------------------------------------------------------------------
def stable_days(spark, agg) -> DataFrame:
    """Dengeli paneldeki (Öğrenci 3) ve 24 saati tam günler + pik/ortalama oranı + pik günü bayrağı."""
    sd = (read_table(spark, "system_daily", agg)
          .where(F.col("stable_panel") & (F.col("n_hours") == 24))
          .withColumn("par", F.col("peak_kwh_per_meter") / F.col("mean_hourly_kwh_per_meter")))
    thr = sd.select(F.percentile_approx("peak_kwh_per_meter", PEAK_DAY_QUANTILE, 100000)).first()[0]
    return sd.withColumn("is_peak_day", F.col("peak_kwh_per_meter") >= F.lit(thr)), float(thr)


def meter_groups(spark, agg) -> tuple[DataFrame, str]:
    """meter_id → cluster_name (Öğrenci 4) + acorn_grouped (Öğrenci 3 meter_profile)."""
    meta = read_table(spark, "meter_profile", agg).select("meter_id", "acorn_grouped")
    if CLUSTER_PATH.exists():
        cl = spark.read.parquet(str(CLUSTER_PATH)).select("meter_id", "cluster_name")
        source = f"Öğrenci 4 küme tablosu ({CLUSTER_PATH.name})"
    elif CLUSTER_CENTERS_CSV.exists():
        cl = assign_to_centers(spark, agg)
        source = "Öğrenci 4 küme merkezlerine en yakın atama (s07a_cluster_centers.csv)"
    else:
        cl = meta.select("meter_id", F.lit("Bilinmiyor").alias("cluster_name"))
        source = "küme bilgisi yok"
    groups = (meta.join(cl, "meter_id", "left")
              .withColumn("cluster_name", F.coalesce("cluster_name", F.lit("Bilinmiyor")))
              .withColumn("acorn_grouped", F.coalesce("acorn_grouped", F.lit("Bilinmiyor")))
              .where(~F.col("meter_id").isin(EXCLUDE_METERS)))
    return groups, source


def assign_to_centers(spark, agg) -> DataFrame:
    """Öğrenci 4'ün profil tanımıyla (eğitim dönemi, yerel saat, toplamı 1) her haneyi en yakın küme merkezine atar.

    KMeans'in atama kuralı da budur (en yakın merkez), yani Öğrenci 4'ün etiketleri yeniden üretilir.
    Küme tablosu (outputs/ogrenci4) Drive'a konmadığı için bu yol gerekir.
    """
    from src.ogrenci4_tahmin.s07a_kumeleme import SHARE_COLS, hourly_profiles
    prof = hourly_profiles(spark, agg)
    cc = pd.read_csv(CLUSTER_CENTERS_CSV)
    centers = spark.createDataFrame(cc[["cluster_name", *SHARE_COLS]].rename(
        columns={c: f"c_{c}" for c in SHARE_COLS}))
    dist = sum((F.col(c) - F.col(f"c_{c}")) ** 2 for c in SHARE_COLS)
    w = Window.partitionBy("meter_id").orderBy("dist")
    return (prof.crossJoin(F.broadcast(centers)).withColumn("dist", dist)
            .withColumn("rk", F.row_number().over(w)).where("rk = 1")
            .select("meter_id", "cluster_name"))


# ---------------------------------------------------------------------------
# A. Pik günleri
# ---------------------------------------------------------------------------
def peak_day_stats(sd: DataFrame) -> dict:
    out = {}
    by_season = (sd.groupBy("season")
                 .agg(F.count("*").alias("days"),
                      F.sum(F.col("is_peak_day").cast("int")).alias("peak_days"),
                      F.avg("peak_kwh_per_meter").alias("mean_peak"),
                      F.max("peak_kwh_per_meter").alias("max_peak"),
                      F.avg("par").alias("mean_par"),
                      F.avg("load_factor").alias("mean_load_factor"),
                      F.avg("peak_hour").alias("mean_peak_hour"))
                 .toPandas().set_index("season"))
    out["by_season"] = {s: {k: r(v) for k, v in by_season.loc[s].items()} for s in SEASONS if s in by_season.index}
    by_month = (sd.groupBy("month").agg(F.count("*").alias("days"),
                                        F.sum(F.col("is_peak_day").cast("int")).alias("peak_days"))
                .orderBy("month").toPandas())
    out["peak_days_by_month"] = {int(m): int(p) for m, p in zip(by_month.month, by_month.peak_days)}
    by_dow = (sd.groupBy("dow").agg(F.avg("peak_kwh_per_meter").alias("mean_peak"),
                                    F.avg("peak_hour").alias("mean_peak_hour"),
                                    F.sum(F.col("is_peak_day").cast("int")).alias("peak_days"))
              .orderBy("dow").toPandas())
    out["by_dow"] = {DOW_TR[int(d) - 1]: {"mean_peak": r(a), "mean_peak_hour": r(h, 2), "peak_days": int(p)}
                     for d, a, h, p in zip(by_dow.dow, by_dow.mean_peak, by_dow.mean_peak_hour, by_dow.peak_days)}
    top = (sd.orderBy(F.desc("peak_kwh_per_meter")).limit(10)
           .select("date", "peak_hour", "peak_kwh_per_meter", "kwh_per_meter", "par", "season", "is_weekend")
           .toPandas())
    out["top10_days"] = [{"date": str(x.date), "peak_hour": int(x.peak_hour), "peak_kwh_per_meter": r(x.peak_kwh_per_meter),
                          "daily_kwh_per_meter": r(x.kwh_per_meter, 3), "par": r(x.par, 3), "season": x.season,
                          "weekend": bool(x.is_weekend)} for x in top.itertuples()]
    # Pik günleri ardışık mı geliyor? (soğuk dalgası gibi dönemler)
    pdays = sd.where("is_peak_day").select("date").orderBy("date").toPandas()["date"]
    pdays = pd.to_datetime(pdays)
    runs = (pdays.diff().dt.days != 1).cumsum()
    lens = runs.value_counts()
    longest = runs[runs == lens.idxmax()]
    out["peak_day_runs"] = {"n_runs": int(lens.size), "longest_run_days": int(lens.max()),
                            "longest_run_start": str(pdays[longest.index[0]].date()),
                            "longest_run_end": str(pdays[longest.index[-1]].date()),
                            "share_in_runs_of_2plus": r((lens[lens >= 2].sum()) / lens.sum(), 3)}
    hour_season = (sd.groupBy("season", "peak_hour").count().toPandas())
    out["peak_hour_by_season"] = {s: {int(h): int(c) for h, c in zip(g.peak_hour, g["count"])}
                                  for s, g in hour_season.groupby("season")}
    return out


def load_duration(spark, agg, sd: DataFrame) -> tuple[dict, pd.DataFrame]:
    """Yük süresi eğrisi: dengeli paneldeki tüm saatler, abone başı yüke göre büyükten küçüğe."""
    sh = (read_table(spark, "system_hourly", agg)
          .join(sd.select("date"), "date", "left_semi")
          .select("hour_ts", "kwh_per_meter"))
    w = Window.orderBy(F.desc("kwh_per_meter"))   # ~15 bin satır: tek bölüm sorun değil
    ranked = sh.withColumn("pct_of_hours", F.percent_rank().over(w) * 100)
    s = sh.agg(F.max("kwh_per_meter").alias("mx"), F.avg("kwh_per_meter").alias("mean"),
               F.count("*").alias("n"),
               F.percentile_approx("kwh_per_meter", [0.5, 0.9, 0.99], 100000).alias("q")).first()
    mx, mean, n = s["mx"], s["mean"], s["n"]
    above = {f"{int(t * 100)}pct_of_max": int(sh.where(F.col("kwh_per_meter") >= t * mx).count())
             for t in (0.9, 0.8)}
    curve = ranked.select("pct_of_hours", "kwh_per_meter").orderBy("pct_of_hours").toPandas()
    idx = np.unique(np.linspace(0, len(curve) - 1, 201).round().astype(int))
    out = {"hours": int(n), "max_kwh_per_meter": r(mx), "mean_kwh_per_meter": r(mean),
           "peak_to_mean": r(mx / mean, 3), "p50": r(s["q"][0]), "p90": r(s["q"][1]), "p99": r(s["q"][2]),
           "hours_above": above,
           "share_hours_above_90pct_of_max": r(above["90pct_of_max"] / n, 5),
           "share_hours_above_80pct_of_max": r(above["80pct_of_max"] / n, 5)}
    return out, curve.iloc[idx].reset_index(drop=True)


# ---------------------------------------------------------------------------
# B. Pike kim katkı yapıyor?
# ---------------------------------------------------------------------------
def group_contribution(spark, agg, sd: DataFrame, groups: DataFrame) -> pd.DataFrame:
    """Sistem pik saatinde her grubun hane payı, enerji payı ve katkı endeksi (tüm günler / pik günleri)."""
    mh = (read_table(spark, "meter_hourly", agg)
          .where(F.col("complete") & ~F.col("meter_id").isin(EXCLUDE_METERS))
          .select("meter_id", "date", "hod", "kwh"))
    peak = sd.select("date", F.col("peak_hour").alias("hod"), "is_peak_day")
    at_peak = mh.join(F.broadcast(peak), ["date", "hod"]).join(F.broadcast(groups), "meter_id", "left")
    # Gün boyu enerji payı (kıyas için): grup günün toplam tüketiminin ne kadarını yapıyor?
    md = (read_table(spark, "meter_daily", agg).where("complete")
          .join(F.broadcast(sd.select("date", "is_peak_day")), "date")
          .join(F.broadcast(groups), "meter_id", "left"))
    frames = []
    for dim in ("cluster_name", "acorn_grouped"):
        day_w = Window.partitionBy("date")
        p = (at_peak.groupBy("date", "is_peak_day", dim)
             .agg(F.sum("kwh").alias("kwh"), F.count("*").alias("meters"))
             .withColumn("energy_share", F.col("kwh") / F.sum("kwh").over(day_w))
             .withColumn("meter_share", F.col("meters") / F.sum("meters").over(day_w)))
        d = (md.groupBy("date", dim).agg(F.sum("kwh").alias("day_kwh"))
             .withColumn("daily_energy_share", F.col("day_kwh") / F.sum("day_kwh").over(day_w)))
        j = p.join(d.select("date", dim, "daily_energy_share"), ["date", dim], "left")
        for label, cond in (("tum_gunler", F.lit(True)), ("pik_gunleri", F.col("is_peak_day"))):
            g = (j.where(cond).groupBy(dim)
                 .agg(F.avg("meter_share").alias("meter_share"),
                      F.avg("energy_share").alias("peak_energy_share"),
                      F.avg("daily_energy_share").alias("daily_energy_share"),
                      F.avg(F.col("kwh") / F.col("meters")).alias("kwh_per_meter_at_peak"))
                 .withColumn("peak_index", F.col("peak_energy_share") / F.col("meter_share"))
                 # Gün boyu payına göre: >1 ise grup pikte gün ortalamasından fazla yük bindiriyor (seviye etkisi ayrılır)
                 .withColumn("peak_vs_daily", F.col("peak_energy_share") / F.col("daily_energy_share"))
                 .withColumnRenamed(dim, "group").withColumn("dimension", F.lit(dim))
                 .withColumn("days", F.lit(label)))
            frames.append(g.toPandas())
    out = pd.concat(frames, ignore_index=True)
    return out[["dimension", "days", "group", "meter_share", "peak_energy_share", "daily_energy_share",
                "peak_index", "peak_vs_daily", "kwh_per_meter_at_peak"]].sort_values(["dimension", "days", "group"])


def coincidence(spark, agg, sd: DataFrame) -> DataFrame:
    """Günlük eşzamanlılık katsayısı: o gün 24 saati tam olan hanelerle hesaplanır.

    CF = max_saat( Σ_hane kWh ) / Σ_hane max_saat(kWh)
    """
    mh = (read_table(spark, "meter_hourly", agg)
          .where(F.col("complete") & ~F.col("meter_id").isin(EXCLUDE_METERS))
          .join(F.broadcast(sd.select("date")), "date", "left_semi")
          .select("meter_id", "date", "hod", "kwh"))
    full = (mh.groupBy("meter_id", "date").agg(F.count("*").alias("h"), F.max("kwh").alias("own_max"))
            .where("h = 24"))
    mh_full = mh.join(full.select("meter_id", "date"), ["meter_id", "date"], "left_semi")
    sys_peak = (mh_full.groupBy("date", "hod").agg(F.sum("kwh").alias("s"))
                .groupBy("date").agg(F.max("s").alias("system_peak_kwh")))
    own = full.groupBy("date").agg(F.sum("own_max").alias("sum_own_max_kwh"), F.count("*").alias("cf_meters"))
    return (sys_peak.join(own, "date")
            .withColumn("coincidence_factor", F.col("system_peak_kwh") / F.col("sum_own_max_kwh"))
            .select("date", "coincidence_factor", "cf_meters"))


def own_peak_alignment(spark, agg, sd: DataFrame, groups: DataFrame) -> dict:
    """Hanenin günlük pik saati (en yüksek yarım saat) sistem pik saatiyle aynı mı / ±1 saat içinde mi?"""
    md = (read_table(spark, "meter_daily", agg)
          .where(F.col("complete") & ~F.col("meter_id").isin(EXCLUDE_METERS))
          .select("meter_id", "date", F.col("peak_hour").alias("own_hour"))
          .join(F.broadcast(sd.select("date", F.col("peak_hour").alias("sys_hour"), "is_peak_day")), "date")
          .withColumn("diff", F.abs(F.col("own_hour") - F.col("sys_hour")))
          .withColumn("exact", (F.col("diff") == 0).cast("int"))
          .withColumn("within1", (F.col("diff") <= 1).cast("int"))
          .join(F.broadcast(groups), "meter_id", "left"))
    tot = md.agg(F.avg("exact"), F.avg("within1")).first()
    pk = md.where("is_peak_day").agg(F.avg("exact"), F.avg("within1")).first()
    by = (md.groupBy("cluster_name").agg(F.avg("exact").alias("exact"), F.avg("within1").alias("within1"))
          .toPandas())
    return {"all_days": {"exact": r(tot[0]), "within_1h": r(tot[1])},
            "peak_days": {"exact": r(pk[0]), "within_1h": r(pk[1])},
            "by_cluster": {x.cluster_name: {"exact": r(x.exact), "within_1h": r(x.within1)} for x in by.itertuples()}}


# ---------------------------------------------------------------------------
# Grafikler
# ---------------------------------------------------------------------------
def figures(days: pd.DataFrame, curve: pd.DataFrame, contrib: pd.DataFrame, thr: float, ld: dict) -> list[str]:
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    names = []
    C = plot_style.SERIES

    # 1) Yük süresi eğrisi
    fig, ax = plt.subplots(figsize=(8, 4))
    ax.plot(curve.pct_of_hours, curve.kwh_per_meter, color=C[0])
    mx = ld["max_kwh_per_meter"]
    ax.axhline(0.9 * mx, color=C[1], lw=1, ls="--")
    ax.text(100, 0.9 * mx, f" maksimumun %90'ı: saatlerin %{ld['share_hours_above_90pct_of_max'] * 100:.2f}'si",
            ha="right", va="bottom", color=C[1], fontsize=9)
    ax.axhline(ld["mean_kwh_per_meter"], color=plot_style.INK2, lw=1, ls=":")
    ax.text(100, ld["mean_kwh_per_meter"], " ortalama", ha="right", va="bottom", color=plot_style.INK2, fontsize=9)
    ax.set_xlabel("Saatlerin yüzdesi (büyükten küçüğe)")
    ax.set_ylabel("kWh / abone / saat")
    ax.set_title("Yük süresi eğrisi (dengeli panel)")
    fig.savefig(FIG_DIR / "ogr5_yuk_suresi.png"); plt.close(fig); names.append("ogr5_yuk_suresi.png")

    # 2) Takvim ısı haritası: satır = haftanın günü, sütun = hafta
    d = days.copy()
    d["date"] = pd.to_datetime(d["date"])
    d["week"] = d["date"] - pd.to_timedelta(d["date"].dt.day_of_week, unit="D")
    piv = d.pivot_table(index=d["date"].dt.day_of_week, columns="week", values="peak_kwh_per_meter")
    fig, ax = plt.subplots(figsize=(12, 2.8))
    im = ax.imshow(piv.values, aspect="auto", cmap=plot_style.SEQ_CMAP, interpolation="nearest")
    ax.set_yticks(range(7)); ax.set_yticklabels(DOW_TR)
    months = [i for i, w in enumerate(piv.columns) if w.day <= 7]
    ax.set_xticks(months[::2])
    ax.set_xticklabels([piv.columns[i].strftime("%Y-%m") for i in months[::2]], rotation=45, ha="right")
    ax.grid(False)
    pk = d[d.is_peak_day]
    wk = {w: i for i, w in enumerate(piv.columns)}
    ax.scatter([wk[w] for w in pk.week], pk.date.dt.day_of_week, s=6, color=C[1], label="pik günü (%90 üstü)")
    ax.legend(loc="upper left", bbox_to_anchor=(0, -0.35), fontsize=8)
    fig.colorbar(im, ax=ax, label="pik yükü\nkWh/abone/saat", pad=0.01)
    ax.set_title("Günlük pik yükü takvimi")
    fig.savefig(FIG_DIR / "ogr5_takvim.png"); plt.close(fig); names.append("ogr5_takvim.png")

    # 3) Mevsime göre pik saati dağılımı
    fig, ax = plt.subplots(figsize=(8, 3.6))
    hours = range(int(d.peak_hour.min()), int(d.peak_hour.max()) + 1)
    width = 0.8 / 4
    for i, s in enumerate(SEASONS):
        g = d[d.season == s].peak_hour.value_counts(normalize=True)
        ax.bar([h + (i - 1.5) * width for h in hours], [g.get(h, 0) for h in hours], width=width,
               color=C[i], label=SEASON_TR[s])
    ax.set_xticks(list(hours)); ax.set_xlabel("Sistem pik saati (GMT)"); ax.set_ylabel("günlerin payı")
    ax.legend(ncol=4); ax.set_title("Pik saati mevsime göre nasıl kayıyor?")
    fig.savefig(FIG_DIR / "ogr5_pik_saat_mevsim.png"); plt.close(fig); names.append("ogr5_pik_saat_mevsim.png")

    # 4) Grup katkısı: hane payı vs pik saatindeki enerji payı (pik günleri)
    sub = contrib[contrib.days == "pik_gunleri"]
    dims = [x for x in ("cluster_name", "acorn_grouped") if x in set(sub.dimension)]
    fig, axes = plt.subplots(1, len(dims), figsize=(6 * len(dims), 3.4), squeeze=False)
    for ax, dim in zip(axes[0], dims):
        g = sub[sub.dimension == dim].sort_values("meter_share")
        y = np.arange(len(g))
        ax.barh(y - 0.2, g.meter_share * 100, height=0.4, color=plot_style.GRID, edgecolor=plot_style.INK2,
                label="hane payı")
        ax.barh(y + 0.2, g.peak_energy_share * 100, height=0.4, color=C[0], label="pik saatindeki enerji payı")
        for yi, (e, idx) in enumerate(zip(g.peak_energy_share, g.peak_index)):
            ax.text(e * 100, yi + 0.2, f"  ×{idx:.2f}", va="center", fontsize=8, color=plot_style.INK)
        ax.set_yticks(y); ax.set_yticklabels(g.group, fontsize=8); ax.set_xlabel("%")
        ax.set_title("Öğrenci 4 tüketim tipleri" if dim == "cluster_name" else "ACORN grupları")
    axes[0][0].legend(loc="lower right", fontsize=8)
    fig.suptitle("Pik günlerinde, sistem pik saatinde yükü kim taşıyor? (×: katkı endeksi)", x=0.01, ha="left",
                 fontsize=11, fontweight="bold")
    fig.tight_layout()
    fig.savefig(FIG_DIR / "ogr5_grup_katki.png"); plt.close(fig); names.append("ogr5_grup_katki.png")

    # 5) Eşzamanlılık katsayısı vs pik yükü
    if "coincidence_factor" in d and d.coincidence_factor.notna().any():
        fig, ax = plt.subplots(figsize=(7, 4))
        for i, s in enumerate(SEASONS):
            g = d[d.season == s]
            ax.scatter(g.peak_kwh_per_meter, g.coincidence_factor, s=10, color=C[i], label=SEASON_TR[s], alpha=0.8)
        ax.axvline(thr, color=plot_style.INK2, ls="--", lw=1)
        ax.text(thr, ax.get_ylim()[1], " pik günü eşiği", va="top", fontsize=8, color=plot_style.INK2)
        ax.set_xlabel("Günlük pik yükü (kWh / abone / saat)"); ax.set_ylabel("Eşzamanlılık katsayısı")
        ax.legend(ncol=4, fontsize=8); ax.set_title("Pik günlerinde haneler daha mı eşzamanlı?")
        fig.savefig(FIG_DIR / "ogr5_eszamanlilik.png"); plt.close(fig); names.append("ogr5_eszamanlilik.png")
    return names


# ---------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--agg", default=str(AGG_DIR), help="Öğrenci 3'ün agg klasörü")
    a = ap.parse_args()

    plot_style.apply()
    spark = get_spark("ogrenci5-pik")
    M: dict = {"input": {"agg": a.agg}, "timings": {}}
    T = Timer(M["timings"])

    with T("01_stable_days"):
        sd, thr = stable_days(spark, a.agg)
        sd = sd.cache()
        n = sd.count()
    M["days"] = {"stable_days": n, "peak_day_quantile": PEAK_DAY_QUANTILE, "peak_day_threshold_kwh_per_meter": r(thr),
                 "peak_days": int(sd.where("is_peak_day").count()),
                 "first": str(sd.agg(F.min("date")).first()[0]), "last": str(sd.agg(F.max("date")).first()[0])}
    print(f"[gün] {n} dengeli gün, pik günü eşiği {thr:.4f} kWh/abone/saat")

    with T("02_groups"):
        groups, src = meter_groups(spark, a.agg)
        groups = groups.cache()
        M["groups"] = {"cluster_source": src,
                       "cluster_sizes": {x.cluster_name: int(x["count"]) for x in
                                         groups.groupBy("cluster_name").count().collect()},
                       "acorn_sizes": {x.acorn_grouped: int(x["count"]) for x in
                                       groups.groupBy("acorn_grouped").count().collect()}}
    print(f"[grup] {src}: {M['groups']['cluster_sizes']}")

    with T("A_peak_days"):
        M["peak_days"] = peak_day_stats(sd)
    with T("A_load_duration"):
        M["load_duration"], curve = load_duration(spark, a.agg, sd)
    with T("B1_group_contribution"):
        contrib = group_contribution(spark, a.agg, sd, groups)
    with T("B2_coincidence"):
        cf = coincidence(spark, a.agg, sd)
        days = (sd.join(cf, "date", "left")
                .select("date", "season", "month", "dow", "is_weekend", "peak_hour", "peak_kwh_per_meter",
                        "kwh_per_meter", "mean_hourly_kwh_per_meter", "par", "load_factor", "is_peak_day",
                        "coincidence_factor", "cf_meters")
                .orderBy("date").toPandas())
    with T("B3_own_peak_alignment"):
        M["own_peak_alignment"] = own_peak_alignment(spark, a.agg, sd, groups)

    cfd = days.dropna(subset=["coincidence_factor"])
    M["coincidence"] = {
        "mean": r(cfd.coincidence_factor.mean()),
        "peak_days": r(cfd[cfd.is_peak_day].coincidence_factor.mean()),
        "other_days": r(cfd[~cfd.is_peak_day].coincidence_factor.mean()),
        "by_season": {s: r(g.coincidence_factor.mean()) for s, g in cfd.groupby("season")},
        "corr_with_peak_load": r(cfd[["coincidence_factor", "peak_kwh_per_meter"]].corr().iloc[0, 1], 3),
        "mean_meters_per_day": r(cfd.cf_meters.mean(), 1)}
    pkc = contrib[(contrib.days == "pik_gunleri")]
    M["contribution_peak_days"] = {
        dim: {x.group: {"meter_share": r(x.meter_share), "peak_energy_share": r(x.peak_energy_share),
                        "daily_energy_share": r(x.daily_energy_share), "peak_index": r(x.peak_index, 3),
                        "peak_vs_daily": r(x.peak_vs_daily, 3)}
              for x in g.itertuples()} for dim, g in pkc.groupby("dimension")}

    METRICS_DIR.mkdir(parents=True, exist_ok=True)
    days.to_csv(METRICS_DIR / "s08a_gunluk_pik.csv", index=False)
    contrib.to_csv(METRICS_DIR / "s08a_grup_katki.csv", index=False)
    curve.to_csv(METRICS_DIR / "s08a_yuk_suresi.csv", index=False)
    with T("figures"):
        M["figures"] = figures(days, curve, contrib, thr, M["load_duration"])
    save_metrics(M, METRICS_DIR / "s08a_pik.json")

    # Kısa özet
    ld, ps = M["load_duration"], M["peak_days"]
    print("\n=== ÖZET ===")
    print(f"Pik günü: {M['days']['peak_days']} gün (eşik {thr:.3f}); aylara göre {ps['peak_days_by_month']}")
    print(f"En uzun ardışık pik dönemi: {ps['peak_day_runs']['longest_run_start']} → "
          f"{ps['peak_day_runs']['longest_run_end']} ({ps['peak_day_runs']['longest_run_days']} gün)")
    print(f"Yük süresi: maks/ortalama ×{ld['peak_to_mean']}, maksimumun %90'ı üstünde "
          f"{ld['hours_above']['90pct_of_max']} saat (%{ld['share_hours_above_90pct_of_max'] * 100:.2f})")
    print(f"Eşzamanlılık: ortalama {M['coincidence']['mean']}, pik günleri {M['coincidence']['peak_days']}, "
          f"diğer günler {M['coincidence']['other_days']}")
    print(f"Hane piki sistem pikiyle aynı saatte: %{M['own_peak_alignment']['all_days']['exact'] * 100:.1f}, "
          f"±1 saat: %{M['own_peak_alignment']['all_days']['within_1h'] * 100:.1f}")
    print(pkc[["dimension", "group", "meter_share", "peak_energy_share", "peak_index", "peak_vs_daily"]].round(3).to_string(index=False))
    print(f"\nSüreler: {M['timings']}")
    spark.stop()


if __name__ == "__main__":
    main()
