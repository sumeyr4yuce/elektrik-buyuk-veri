"""
Öğrenci 3 — Aggregation performans ölçümleri (PySpark).

Girdi : Öğrenci 1'in iç içe alt kümeleri  <data>/subsets/<100k|1m|5m>/<csv|parquet>
Çıktı : <out>/metrics/s06b_benchmark.json
        <out>/docs/figures/ogr3_benchmark.png, ogr3_cache_partition.png

Ölçülen iş yükü (her biri `noop` hedefine yazılarak tamamen çalıştırılır; sonuç diske yazılmaz):
  Q1 meter_hourly   abone × saat toplamı
  Q2 meter_daily    abone × gün toplamı, günün en yüksek yarım saati, pik saati
  Q3 meter_weekly   abone × hafta (Q2'nin üstüne)
  Q4 system_daily   gün bazında tüm aboneler (Q2'nin üstüne)

Deneyler
  E1  veri boyutu (100K/1M/5M) × format (CSV/Parquet) × API (DataFrame/Spark SQL)   — cache yok
  E2  cache etkisi: aynı 4 sorgu, yarım saatlik taban tablo cache'li ve cache'siz
  E3  shuffle partition sayısı (5M Parquet)
  E4  DataFrame ve SQL'in fiziksel planı aynı mı? Sonuçları aynı mı?

Her ölçüm --repeats kez tekrarlanır, medyan raporlanır. İlk ölçümden önce JVM ısınması için bir deneme yapılır.
Süreler makineye bağlıdır; karşılaştırmalar aynı makinede yapılan ölçümler arasında anlamlıdır.

Çalıştırma:
    python -m src.ogrenci3_aggregation.s06b_benchmark --data /content/data_local --out outputs/ogrenci3
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import re
import statistics
import time
from pathlib import Path

from src.common.spark_session import get_spark  # UTC sabitlemesi bu import ile yapılır

import matplotlib  # noqa: E402

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from src.common.schema import CANONICAL_SCHEMA  # noqa: E402
from src.common.utils import dir_size_bytes  # noqa: E402
from src.ogrenci1_veri_hazirlama import plot_style  # noqa: E402
from src.ogrenci3_aggregation.s06_aggregations import EXCLUDE_METERS, to_base  # noqa: E402

SIZES = ["100k", "1m", "5m"]
FORMATS = ["csv", "parquet"]
APIS = ["dataframe", "sql"]
QUERIES = ["Q1_meter_hourly", "Q2_meter_daily", "Q3_meter_weekly", "Q4_system_daily"]


# ---------------------------------------------------------------------------
# Okuma
# ---------------------------------------------------------------------------
def read_subset(spark, data: Path, size: str, fmt: str) -> DataFrame:
    path = str(data / "subsets" / size / fmt)
    if fmt == "parquet":
        return spark.read.parquet(path)
    # CSV: inferSchema yerine sabit şema (Öğrenci 1 tasarım kararı 3). Kolon sırası başlıktan okunur.
    header = spark.read.option("header", True).csv(path).columns
    types = {f.name: f.dataType for f in CANONICAL_SCHEMA.fields}
    schema = T.StructType([T.StructField(c, types.get(c, T.StringType()), True) for c in header])
    return spark.read.option("header", True).schema(schema).csv(path)


# ---------------------------------------------------------------------------
# İş yükü: aynı 4 sorgu, iki API ile
# ---------------------------------------------------------------------------
def queries_df(base: DataFrame) -> dict[str, DataFrame]:
    hourly = (base.groupBy("meter_id", "hour_ts")
              .agg(F.sum("kwh").alias("kwh"), F.count("*").alias("n_slots")))
    daily = (base.groupBy("meter_id", "date")
             .agg(F.sum("kwh").alias("kwh"), F.count("*").alias("n_slots"),
                  F.max("kwh").alias("max_hh_kwh"), F.max_by("hod", "kwh").alias("peak_hour")))
    weekly = (daily.groupBy("meter_id", F.to_date(F.date_trunc("week", "date")).alias("week"))
              .agg(F.sum("kwh").alias("kwh"), F.count("*").alias("n_days")))
    system = (daily.where(F.col("n_slots") == 48).groupBy("date")
              .agg(F.sum("kwh").alias("total_kwh"), F.count("*").alias("active_meters"),
                   F.avg("kwh").alias("kwh_per_meter")))
    return dict(zip(QUERIES, [hourly, daily, weekly, system]))


SQL = {
    "Q1_meter_hourly": """
        SELECT meter_id, hour_ts, SUM(kwh) AS kwh, COUNT(*) AS n_slots
        FROM base GROUP BY meter_id, hour_ts""",
    "Q2_meter_daily": """
        SELECT meter_id, date, SUM(kwh) AS kwh, COUNT(*) AS n_slots,
               MAX(kwh) AS max_hh_kwh, MAX_BY(hod, kwh) AS peak_hour
        FROM base GROUP BY meter_id, date""",
    "Q3_meter_weekly": """
        SELECT meter_id, TO_DATE(DATE_TRUNC('week', date)) AS week, SUM(kwh) AS kwh, COUNT(*) AS n_days
        FROM daily GROUP BY meter_id, TO_DATE(DATE_TRUNC('week', date))""",
    "Q4_system_daily": """
        SELECT date, SUM(kwh) AS total_kwh, COUNT(*) AS active_meters, AVG(kwh) AS kwh_per_meter
        FROM daily WHERE n_slots = 48 GROUP BY date""",
}


def queries_sql(spark, base: DataFrame) -> dict[str, DataFrame]:
    base.createOrReplaceTempView("base")
    spark.sql(SQL["Q2_meter_daily"]).createOrReplaceTempView("daily")
    return {q: spark.sql(SQL[q]) for q in QUERIES}


def build(spark, data: Path, size: str, fmt: str, api: str, cache: bool = False):
    base, _ = to_base(read_subset(spark, data, size, fmt), EXCLUDE_METERS)
    if cache:
        base = base.cache()
    qs = queries_df(base) if api == "dataframe" else queries_sql(spark, base)
    return base, qs


def run_queries(qs: dict[str, DataFrame]) -> dict[str, float]:
    """Her sorguyu `noop` hedefine yazarak tamamen çalıştırır (count() bazı adımları atlayabilir)."""
    t = {}
    for name, df in qs.items():
        t0 = time.perf_counter()
        df.write.format("noop").mode("overwrite").save()
        t[name] = time.perf_counter() - t0
    return t


def median_dict(runs: list[dict]) -> dict:
    return {k: round(statistics.median(r[k] for r in runs), 3) for k in runs[0]}


# ---------------------------------------------------------------------------
# Deneyler
# ---------------------------------------------------------------------------
def e1_size_format_api(spark, data, sizes, repeats) -> dict:
    res = {}
    for size in sizes:
        for fmt in FORMATS:
            for api in APIS:
                runs = []
                for _ in range(repeats):
                    spark.catalog.clearCache()
                    t0 = time.perf_counter()
                    _, qs = build(spark, data, size, fmt, api)
                    q = run_queries(qs)
                    q["total"] = time.perf_counter() - t0
                    runs.append(q)
                m = median_dict(runs)
                m["all_totals"] = [round(r["total"], 3) for r in runs]
                res[f"{size}|{fmt}|{api}"] = m
                print(f"  E1 {size:>4} {fmt:>7} {api:>9}: {m['total']:6.2f} sn")
    return res


def e2_cache(spark, data, sizes, repeats) -> dict:
    """Aynı 4 sorgu: taban tablo cache'li mi? Cache'siz her sorgu kaynağı baştan okur ve dönüştürür."""
    res = {}
    for size in sizes:
        for fmt in FORMATS:
            out = {}
            for cache in (False, True):
                runs = []
                for _ in range(repeats):
                    spark.catalog.clearCache()
                    t0 = time.perf_counter()
                    base, qs = build(spark, data, size, fmt, "dataframe", cache=cache)
                    if cache:
                        base.count()  # cache'i doldur
                    t_fill = time.perf_counter() - t0
                    q = run_queries(qs)
                    q["cache_fill"] = t_fill if cache else 0.0
                    q["total"] = time.perf_counter() - t0
                    runs.append(q)
                    base.unpersist()
                out["cache" if cache else "no_cache"] = median_dict(runs)
            out["speedup_total"] = round(out["no_cache"]["total"] / out["cache"]["total"], 2)
            q_only = lambda d: sum(d[q] for q in QUERIES)  # noqa: E731
            out["speedup_queries_only"] = round(q_only(out["no_cache"]) / q_only(out["cache"]), 2)
            res[f"{size}|{fmt}"] = out
            print(f"  E2 {size:>4} {fmt:>7}: cache'siz {out['no_cache']['total']:.2f} sn | "
                  f"cache'li {out['cache']['total']:.2f} sn (toplam x{out['speedup_total']}, "
                  f"yalnız sorgular x{out['speedup_queries_only']})")
    return res


def e3_partitions(spark, data, size, repeats, values=(4, 16, 64, 200)) -> dict:
    res = {}
    old = spark.conf.get("spark.sql.shuffle.partitions")
    for n in values:
        spark.conf.set("spark.sql.shuffle.partitions", str(n))
        runs = []
        for _ in range(repeats):
            spark.catalog.clearCache()
            t0 = time.perf_counter()
            _, qs = build(spark, data, size, "parquet", "dataframe")
            q = run_queries(qs)
            q["total"] = time.perf_counter() - t0
            runs.append(q)
        res[str(n)] = median_dict(runs)
        print(f"  E3 {size} shuffle.partitions={n:>3}: {res[str(n)]['total']:.2f} sn")
    spark.conf.set("spark.sql.shuffle.partitions", old)
    return {"size": size, "adaptive_enabled": spark.conf.get("spark.sql.adaptive.enabled"), "runs": res}


def _ops(df: DataFrame) -> list[str]:
    txt = df._jdf.queryExecution().executedPlan().toString()
    return re.findall(r"(HashAggregate|SortAggregate|ObjectHashAggregate|Exchange|FileScan|Filter|Project|Sort)", txt)


def e4_equivalence(spark, data) -> dict:
    spark.catalog.clearCache()
    _, a = build(spark, data, "100k", "parquet", "dataframe")
    _, b = build(spark, data, "100k", "parquet", "sql")
    res = {}
    for q in QUERIES:
        da, db = a[q], b[q]
        same_rows = da.count() == db.count() and da.exceptAll(db).count() == 0 and db.exceptAll(da).count() == 0
        res[q] = {"same_result": bool(same_rows), "same_physical_operators": _ops(da) == _ops(db),
                  "operators": " → ".join(_ops(da))}
    return res


# ---------------------------------------------------------------------------
# Grafikler
# ---------------------------------------------------------------------------
def figures(B: dict, rows: dict, fig_dir: Path) -> dict:
    plot_style.apply()
    C = plot_style.SERIES
    fig_dir.mkdir(parents=True, exist_ok=True)
    out = {}
    sizes = [s for s in SIZES if s in rows]
    x = [rows[s] for s in sizes]

    fig, ax = plt.subplots(1, 2, figsize=(11, 4))
    styles = {("csv", "dataframe"): (C[1], "-"), ("csv", "sql"): (C[1], "--"),
              ("parquet", "dataframe"): (C[0], "-"), ("parquet", "sql"): (C[0], "--")}
    for (fmt, api), (c, ls) in styles.items():
        t = [B["e1"][f"{s}|{fmt}|{api}"]["total"] for s in sizes]
        lab = f"{fmt.upper()} · {'DataFrame' if api == 'dataframe' else 'SQL'}"
        ax[0].plot(x, t, color=c, ls=ls, marker="o", label=lab)
        ax[1].plot(x, [r / s for r, s in zip(x, t)], color=c, ls=ls, marker="o", label=lab)
    for a_ in ax:
        a_.set_xscale("log"); a_.set_xticks(x); a_.set_xticklabels([s.upper() for s in sizes])
        a_.set_xlabel("Veri boyutu (satır)")
    ax[0].set_ylabel("Süre (sn, medyan)"); ax[0].set_title("4 aggregation sorgusunun toplam süresi")
    ax[1].set_ylabel("Satır / sn"); ax[1].set_title("İşleme hızı"); ax[1].legend()
    ax[1].yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v/1e3:.0f}K"))
    fig.tight_layout(); p = fig_dir / "ogr3_benchmark.png"; fig.savefig(p); plt.close(fig); out["benchmark"] = p.name

    fig, ax = plt.subplots(1, 2, figsize=(11, 4))
    w = 0.2
    idx = list(range(len(sizes)))
    bars = [("csv", "no_cache", C[1], 0.45, "CSV · cache yok"), ("csv", "cache", C[1], 1.0, "CSV · cache var"),
            ("parquet", "no_cache", C[0], 0.45, "Parquet · cache yok"), ("parquet", "cache", C[0], 1.0, "Parquet · cache var")]
    for j, (fmt, k, c, al, lab) in enumerate(bars):
        vals = [B["e2"][f"{s}|{fmt}"][k]["total"] for s in sizes]
        ax[0].bar([i + (j - 1.5) * w for i in idx], vals, w, color=c, alpha=al, label=lab)
    ax[0].set_xticks(idx); ax[0].set_xticklabels([s.upper() for s in sizes])
    ax[0].set_ylabel("Süre (sn, cache doldurma dahil)"); ax[0].set_title("Cache etkisi (4 sorgu)")
    ax[0].legend(fontsize=8)
    parts = B["e3"]["runs"]
    ax[1].bar(list(parts), [parts[k]["total"] for k in parts], color=C[2])
    ax[1].set_xlabel("spark.sql.shuffle.partitions"); ax[1].set_ylabel("Süre (sn)")
    ax[1].set_title(f"Shuffle partition sayısı ({B['e3']['size'].upper()} Parquet)")
    fig.tight_layout(); p = fig_dir / "ogr3_cache_partition.png"; fig.savefig(p); plt.close(fig)
    out["cache_partition"] = p.name
    return out


# ---------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data", help="subsets/ klasörünü içeren dizin (Öğrenci 1'in ebv_data'sı)")
    ap.add_argument("--out", default="outputs/ogrenci3")
    ap.add_argument("--sizes", nargs="+", default=SIZES)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--skip", nargs="*", default=[], choices=["e1", "e2", "e3", "e4"])
    a = ap.parse_args()

    data, out = Path(a.data), Path(a.out)
    sizes = [s for s in a.sizes if (data / "subsets" / s / "parquet").exists()]
    if not sizes:
        raise SystemExit(f"{data}/subsets altında alt küme bulunamadı.")
    (out / "metrics").mkdir(parents=True, exist_ok=True)

    spark = get_spark("ogrenci3-benchmark")
    B = {"data": str(data), "sizes": sizes, "repeats": a.repeats}
    B["environment"] = {
        "spark": spark.version, "master": spark.sparkContext.master,
        "cores": os.cpu_count(), "driver_memory": spark.conf.get("spark.driver.memory"),
        "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
        "adaptive": spark.conf.get("spark.sql.adaptive.enabled"),
        "python": platform.python_version(), "machine": platform.platform(),
    }
    rows = {}
    for s in sizes:
        rows[s] = spark.read.parquet(str(data / "subsets" / s / "parquet")).count()
        B.setdefault("input", {})[s] = {
            "rows": rows[s],
            **{f"{f}_bytes": dir_size_bytes(data / "subsets" / s / f) for f in FORMATS
               if (data / "subsets" / s / f).exists()},
        }

    print("Isınma turu...")
    _, qs = build(spark, data, sizes[0], "parquet", "dataframe"); run_queries(qs)

    if "e1" not in a.skip:
        print("E1: boyut × format × API"); B["e1"] = e1_size_format_api(spark, data, sizes, a.repeats)
    if "e2" not in a.skip:
        print("E2: cache"); B["e2"] = e2_cache(spark, data, sizes, a.repeats)
    if "e3" not in a.skip:
        print("E3: shuffle partition"); B["e3"] = e3_partitions(spark, data, sizes[-1], a.repeats)
    if "e4" not in a.skip:
        print("E4: DataFrame = SQL?"); B["e4"] = e4_equivalence(spark, data)
        print("  " + ", ".join(f"{q}: sonuç {'=' if v['same_result'] else '≠'}, plan "
                               f"{'=' if v['same_physical_operators'] else '≠'}" for q, v in B["e4"].items()))

    if not a.skip:
        B["figures"] = figures(B, rows, out / "docs" / "figures")
    (out / "metrics" / "s06b_benchmark.json").write_text(
        json.dumps(B, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    print(f"Bitti. {out/'metrics'/'s06b_benchmark.json'}")
    spark.stop()


if __name__ == "__main__":
    main()
