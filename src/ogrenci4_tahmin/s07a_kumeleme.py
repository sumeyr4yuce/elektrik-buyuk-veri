"""
Öğrenci 4 (1/3) — Kullanıcı profili: tüketim şekline göre hane kümeleme (Spark MLlib KMeans).

Neden ACORN yerine tüketim şekli?
  Öğrenci 1 §6: ACORN grupları *seviyede* ayrışıyor (×1.48) ama gün içi *şekilleri* neredeyse aynı (r ≥ 0.969).
  Öğrenci 3 §7: hanelerin %60'ı akşam, %15'i sabah pik yapıyor; geri kalanı gün içine/geceye dağılıyor.
  Yani "kim ne zaman tüketiyor" sorusunu demografi değil, hanenin kendi 24 saatlik profili cevaplıyor.

Yöntem
  1. meter_hourly (yalnız tam saatler) → hane × YEREL saat (Londra) ortalama tüketim.
     Yerel saat: insanlar yaz saatine göre yaşar; GMT'de yazın akşam piki 1 saat erkene kayar.
  2. Her hanenin 24 değeri kendi toplamına bölünür → seviye etkisi gider, yalnızca şekil kalır.
  3. pivot ile hane başına 24 kolonlu vektör → KMeans, k = 2..6, silhouette en yüksek olan seçilir.
  4. İki aşama: ilk turun kazananı "küçük ve çok farklı bir grup + geri kalan herkes" ise (silhouette o
     küçük grup çok uzakta olduğu için yüksek çıkar), o grup ayrılır ve kalan haneler kendi içinde yeniden
     kümelenir. Böylece hem uç profil (gece ısıtması) hem de çoğunluğun içindeki fark görünür.
  5. SADECE EĞİTİM DÖNEMİ kullanılır: küme etiketi tahmin modelinde öznitelik olacağı için test dönemini
     görmemeli (veri sızıntısı olmasın).

Çıktı
  outputs/ogrenci4/meter_cluster.parquet   meter_id, cluster, cluster_name  (s07b okur)
  metrics/s07a_clusters.json, metrics/s07a_cluster_centers.csv
  docs/figures/ogr4_kume_profilleri.png, ogr4_kume_acorn.png

Çalıştırma:
    python -m src.ogrenci4_tahmin.s07a_kumeleme
"""
from __future__ import annotations

import argparse
import time

from src.common.spark_session import get_spark  # UTC sabitlemesi bu import ile yapılır
from src.common.config import FIG_DIR, METRICS_DIR, SEED
from src.common.utils import save_metrics
from src.ogrenci4_tahmin.common import (AGG_DIR, EXCLUDE_METERS, LONDON_TZ, OUT_DIR,  # noqa: E402
                                        TEST_START, TRAIN_START, read_table)

import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from pyspark.ml.clustering import KMeans  # noqa: E402
from pyspark.ml.evaluation import ClusteringEvaluator  # noqa: E402
from pyspark.ml.feature import VectorAssembler  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from src.ogrenci1_veri_hazirlama import plot_style  # noqa: E402

HOURS = list(range(24))
SHARE_COLS = [f"h{h:02d}" for h in HOURS]
SMALL_GROUP_SHARE = 0.10   # ilk turda hanelerin %10'undan azını içeren küme "uç grup" sayılır


def hourly_profiles(spark, agg_dir):
    """Hane × yerel saat → 24 kolonlu normalize profil (eğitim dönemi)."""
    mh = (read_table(spark, "meter_hourly", agg_dir)
          .where(F.col("complete"))
          .where(~F.col("meter_id").isin(EXCLUDE_METERS))
          .where((F.col("date") >= TRAIN_START) & (F.col("date") < TEST_START))
          .withColumn("lhour", F.hour(F.from_utc_timestamp("hour_ts", LONDON_TZ))))
    avg = mh.groupBy("meter_id", "lhour").agg(F.avg("kwh").alias("kwh"))
    wide = (avg.groupBy("meter_id").pivot("lhour", HOURS).agg(F.first("kwh"))
            .na.drop())  # 24 saatin hepsi gözlenmiş haneler
    wide = wide.toDF("meter_id", *SHARE_COLS)
    total = sum(F.col(c) for c in SHARE_COLS)
    return wide.select("meter_id", *[(F.col(c) / total).alias(c) for c in SHARE_COLS],
                       total.alias("mean_daily_kwh"))


def search_k(vec, kmin: int, kmax: int) -> dict:
    """k = kmin..kmax için KMeans; silhouette'e göre en iyisini seçer (en küçük küme ≥ 5 hane)."""
    ev = ClusteringEvaluator(featuresCol="features", predictionCol="cluster", metricName="silhouette")
    scores, sizes, models = {}, {}, {}
    for k in range(kmin, kmax + 1):
        m = KMeans(k=k, seed=SEED, featuresCol="features", predictionCol="cluster", maxIter=50).fit(vec)
        scores[k] = round(ev.evaluate(m.transform(vec)), 4)
        sizes[k] = sorted(m.summary.clusterSizes, reverse=True)
        models[k] = m
        print(f"  k={k}: silhouette={scores[k]}  küme boyları={sizes[k]}")
    valid = [k for k in scores if min(sizes[k]) >= 5] or list(scores)
    best = max(valid, key=lambda k: scores[k])
    return {"scores": scores, "sizes": sizes, "models": models, "best_k": best,
            "report": {"silhouette": {str(k): v for k, v in scores.items()},
                       "cluster_sizes": {str(k): v for k, v in sizes.items()}, "best_k": best}}


def name_cluster(center: np.ndarray) -> str:
    """Merkez profilin şeklinden okunur bir ad üretir (saatler yerel)."""
    peak = int(np.argmax(center))
    night = center[0:6].sum()
    morning = center[6:10].sum()
    evening = center[17:22].sum()
    day = center[10:17].sum()
    if night >= 0.30:
        kind = "Gece ağırlıklı"          # ör. gece tarifeli elektrikli ısıtma (Economy 7)
    elif 6 <= peak <= 10 or morning >= evening:
        kind = "Sabah pikli"
    elif 17 <= peak <= 18:
        kind = "Erken akşam pikli, gündüz yüksek" if day >= 0.32 else "Erken akşam pikli"
    elif 19 <= peak <= 23:
        kind = "Geç akşam pikli"
    else:
        kind = "Gün içi düz"
    return f"{kind} ({peak:02d}:00)"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--agg", default=str(AGG_DIR))
    ap.add_argument("--kmin", type=int, default=2)
    ap.add_argument("--kmax", type=int, default=6)
    args = ap.parse_args()

    plot_style.apply()
    spark = get_spark("ogrenci4-kume")
    M: dict = {"period": {"train_start": TRAIN_START, "train_end_exclusive": TEST_START}, "timings": {}}

    t0 = time.perf_counter()
    prof = hourly_profiles(spark, args.agg).cache()
    n = prof.count()
    M["timings"]["profiles"] = round(time.perf_counter() - t0, 3)
    M["meters"] = n
    print(f"[profil] {n} hane, 24 saatlik normalize profil")

    vec = VectorAssembler(inputCols=SHARE_COLS, outputCol="features").transform(prof).cache()

    # --- Aşama 1: tüm haneler ---------------------------------------------
    t0 = time.perf_counter()
    s1 = search_k(vec, args.kmin, args.kmax)
    M["stage1"] = s1["report"]
    print(f"[aşama 1] en iyi k={s1['best_k']} (silhouette {s1['scores'][s1['best_k']]}), "
          f"küme boyları {s1['sizes'][s1['best_k']]}")

    m1 = s1["models"][s1["best_k"]]
    sizes = m1.summary.clusterSizes
    small = [i for i, sz in enumerate(sizes) if sz < SMALL_GROUP_SHARE * n]
    if s1["best_k"] == 2 and len(small) == 1:
        # --- Aşama 2: uç grubu ayır, kalanları yeniden kümele -------------
        lab1 = m1.transform(vec).select("meter_id", "features", F.col("cluster").alias("c1"))
        special = lab1.where(F.col("c1") == small[0])
        rest = lab1.where(F.col("c1") != small[0]).drop("c1").cache()
        s2 = search_k(rest, max(args.kmin, 2), args.kmax)
        M["stage2"] = s2["report"]
        print(f"[aşama 2] kalan {rest.count()} hane: en iyi k={s2['best_k']} "
              f"(silhouette {s2['scores'][s2['best_k']]}), küme boyları {s2['sizes'][s2['best_k']]}")
        m2 = s2["models"][s2["best_k"]]
        centers = np.vstack([np.array(m2.clusterCenters()), np.array(m1.clusterCenters())[small[0]]])
        k_special = s2["best_k"]
        labelled = (m2.transform(rest).select("meter_id", "cluster")
                    .unionByName(special.select("meter_id", F.lit(k_special).alias("cluster"))))
        M["method"] = "iki aşamalı KMeans"
    else:
        centers = np.array(m1.clusterCenters())
        labelled = m1.transform(vec).select("meter_id", "cluster")
        M["method"] = "tek aşamalı KMeans"
    M["timings"]["kmeans_search"] = round(time.perf_counter() - t0, 3)
    best_k = len(centers)
    M["final_k"] = best_k

    # Kümeleri akşam payına göre sırala → numaralar her çalıştırmada aynı anlama gelsin
    order = np.argsort(-centers[:, 17:22].sum(axis=1))
    remap = {int(old): new for new, old in enumerate(order)}
    names = {remap[i]: name_cluster(centers[i]) for i in range(best_k)}
    seen: dict[str, int] = {}
    for i in sorted(names):
        seen[names[i]] = seen.get(names[i], 0) + 1
        if seen[names[i]] > 1:
            names[i] = f"{names[i]} #{seen[names[i]]}"

    mapping = spark.createDataFrame([(o, n_, names[n_]) for o, n_ in remap.items()],
                                    "old INT, cluster INT, cluster_name STRING")
    assigned = (labelled.withColumnRenamed("cluster", "old")
                .join(prof.select("meter_id", "mean_daily_kwh"), "meter_id")
                .join(mapping, "old").drop("old"))

    # ACORN ile çapraz tablo (meter_profile'dan etiket)
    meta = read_table(spark, "meter_profile", args.agg).select("meter_id", "acorn_grouped")
    cross = (assigned.join(meta, "meter_id", "left")
             .groupBy("cluster", "cluster_name", "acorn_grouped").count().toPandas())

    out = OUT_DIR / "meter_cluster.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    assigned.select("meter_id", "cluster", "cluster_name").coalesce(1).write.mode("overwrite").parquet(str(out))

    pdf = assigned.toPandas()
    summary = (pdf.groupby(["cluster", "cluster_name"])
               .agg(meters=("meter_id", "count"), mean_daily_kwh=("mean_daily_kwh", "mean"))
               .reset_index().sort_values("cluster"))
    M["clusters"] = [
        {"cluster": int(r.cluster), "name": r.cluster_name, "meters": int(r.meters),
         "share": round(r.meters / n, 4), "mean_daily_kwh": round(float(r.mean_daily_kwh), 3),
         "peak_hour_local": int(np.argmax(centers[order[int(r.cluster)]])),
         "night_share": round(float(centers[order[int(r.cluster)]][0:6].sum()), 4),
         "day_share": round(float(centers[order[int(r.cluster)]][10:17].sum()), 4),
         "evening_share": round(float(centers[order[int(r.cluster)]][17:22].sum()), 4)}
        for r in summary.itertuples()]
    M["acorn_crosstab"] = cross.to_dict(orient="records")

    cc = pd.DataFrame(centers[order], columns=SHARE_COLS)
    cc.insert(0, "cluster_name", [names[i] for i in range(best_k)])
    cc.insert(0, "cluster", range(best_k))
    METRICS_DIR.mkdir(parents=True, exist_ok=True)
    cc.to_csv(METRICS_DIR / "s07a_cluster_centers.csv", index=False)

    # --- Grafikler ---------------------------------------------------------
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig, ax = plt.subplots(figsize=(8.5, 4.2))
    for i in range(best_k):
        sz = int(summary.loc[summary.cluster == i, "meters"].iloc[0])
        ax.plot(HOURS, 100 * centers[order[i]], label=f"{names[i]} · {sz} hane")
    ax.set_xticks(range(0, 24, 3)); ax.set_xticklabels([f"{h:02d}:00" for h in range(0, 24, 3)])
    ax.set_xlabel("Yerel saat (Londra)"); ax.set_ylabel("Günlük tüketimdeki pay (%)")
    ax.set_title(f"Hane profilleri: {M['method']}, {best_k} küme (eğitim dönemi)")
    ax.legend(loc="upper left", fontsize=8)
    fig.tight_layout(); fig.savefig(FIG_DIR / "ogr4_kume_profilleri.png"); plt.close(fig)

    ct = cross.pivot_table(index="cluster_name", columns="acorn_grouped", values="count", fill_value=0)
    ct = ct.reindex([names[i] for i in range(best_k)]).fillna(0)
    ct = ct[[c for c in ["Affluent", "Comfortable", "Adversity"] if c in ct.columns]]
    share = ct.div(ct.sum(axis=0), axis=1) * 100
    fig, ax = plt.subplots(figsize=(7.5, 3.6))
    bottom = np.zeros(len(share.columns))
    for i, (name, row) in enumerate(share.iterrows()):
        ax.bar(share.columns, row.values, bottom=bottom, label=name, color=plot_style.SERIES[i])
        bottom += row.values
    ax.set_ylabel("ACORN grubundaki hanelerin payı (%)")
    ax.set_title("Her ACORN grubunda profil kümelerinin dağılımı")
    ax.legend(fontsize=8, bbox_to_anchor=(1.01, 1), loc="upper left")
    fig.tight_layout(); fig.savefig(FIG_DIR / "ogr4_kume_acorn.png"); plt.close(fig)

    save_metrics(M, METRICS_DIR / "s07a_clusters.json")
    print(summary.to_string(index=False))
    print(f"[bitti] {out}")


if __name__ == "__main__":
    main()
