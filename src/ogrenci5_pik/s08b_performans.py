"""
Öğrenci 5 (2/3) — Performans karşılaştırması: aynı pik talep sorgusu Spark ve pandas ile.

Soru
  Öğrenci 3 Spark'ı kendi içinde ölçtü (CSV/Parquet, DataFrame/SQL, cache, partition sayısı).
  Burada asıl büyük veri sorusu soruluyor: Spark, tek makinelik klasik araçtan (pandas) daha mı iyi,
  hangi veri boyutundan sonra? Bellek açısından tüm veri (167M satır) tek makineye sığar mı?

İş yükü (iki motorda birebir aynı mantık; Öğrenci 3'ün system_daily pik tanımı)
  1. Oku (CSV veya Parquet), yalnız meter_id, ts, kwh kolonları
  2. Temizle: kwh boş olmayan satırlar, MAC000037 hariç, (meter_id, ts) tekrarları atılır
  3. Hane × saat toplamı; yalnız tam saatler (2 yarım saat)
  4. Sistem × saat: abone başı ortalama yük
  5. Gün bazında pik saati, pik yükü, ortalama yük, yük faktörü (yalnız 24 saati olan günler)
  6. Pik günü eşiği (%90'lık dilim) ve pik günü sayısı
  Sonuç her iki motorda da küçük bir pandas tablosu olarak sürücüye gelir.

Ölçüm
  * Her (motor, boyut, format) ayrı bir Python sürecinde çalışır: bellek ölçümleri birbirini etkilemesin.
  * Süre: okuma dahil uçtan uca. İlk çalıştırma "soğuk" olarak ayrı kaydedilir; rapor edilen değer sonraki
    tekrarların medyanı. Spark oturumunun açılma süresi ayrıca kaydedilir (sorgu süresine dahil değil).
  * Bellek: süreç ağacının (Python + Spark'ın Java süreci) en yüksek RSS değeri, 0,05 sn aralıkla örneklenir.
  * Doğruluk: iki motorun günlük pik saatleri ve pik yükleri karşılaştırılır.

Girdi : Öğrenci 1'in alt kümeleri  <data>/subsets/<100k|1m|5m>/<csv|parquet>  (Drive: ebv_data/subsets)
Çıktı : metrics/s08b_performans.json, metrics/s08b_performans.csv, docs/figures/ogr5_performans.png

Çalıştırma:
    python -m src.ogrenci5_pik.s08b_performans --data data --repeats 3
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

from src.common.config import FIG_DIR, METRICS_DIR, ROOT, SUBSET_SIZES
from src.ogrenci5_pik.common import EXCLUDE_METERS, OUT_DIR, PEAK_DAY_QUANTILE

SIZES = ["100k", "1m", "5m"]
FORMATS = ["csv", "parquet"]
ENGINES = ["pandas", "spark"]
CODE_ROOT = Path(__file__).resolve().parents[2]   # src/ içeren klasör (alt süreç buradan çalışır)
FULL_ROWS = 167_000_000   # README: tam LCL verisi ~167 milyon satır


# ---------------------------------------------------------------------------
# Bellek örnekleyici
# ---------------------------------------------------------------------------
class PeakRSS:
    """Bu süreç ve tüm alt süreçlerinin (Spark'ın JVM'i) toplam RSS'inin en yüksek değeri (MB)."""

    def __init__(self, interval=0.05):
        import psutil
        self.proc = psutil.Process()
        self.interval, self.peak, self._stop = interval, 0, threading.Event()

    def _rss(self):
        total = 0
        for p in [self.proc, *self.proc.children(recursive=True)]:
            try:
                total += p.memory_info().rss
            except Exception:
                pass
        return total

    def _loop(self):
        while not self._stop.is_set():
            self.peak = max(self.peak, self._rss())
            time.sleep(self.interval)

    def __enter__(self):
        self.peak = self._rss()
        self.t = threading.Thread(target=self._loop, daemon=True)
        self.t.start()
        return self

    def __exit__(self, *a):
        self._stop.set()
        self.t.join()
        self.peak = max(self.peak, self._rss())

    @property
    def mb(self):
        return round(self.peak / 2**20, 1)


# ---------------------------------------------------------------------------
# İş yükü: pandas
# ---------------------------------------------------------------------------
def run_pandas(path: Path, fmt: str):
    import pandas as pd
    cols = ["meter_id", "ts", "kwh"]
    if fmt == "parquet":
        df = pd.read_parquet(path, columns=cols)
    else:
        files = sorted(path.glob("*.csv"))
        df = pd.concat([pd.read_csv(f, usecols=cols) for f in files], ignore_index=True)
    ts = df["ts"] if pd.api.types.is_datetime64_any_dtype(df["ts"]) \
        else pd.to_datetime(df["ts"], utc=True, format="ISO8601")
    if getattr(ts.dt, "tz", None) is not None:
        ts = ts.dt.tz_convert("UTC").dt.tz_localize(None)
    df["ts"] = ts
    rows_in = len(df)
    df = df[df["kwh"].notna() & ~df["meter_id"].isin(EXCLUDE_METERS)].drop_duplicates(["meter_id", "ts"])
    df["hour_ts"] = df["ts"].dt.floor("h")
    mh = df.groupby(["meter_id", "hour_ts"], sort=False)["kwh"].agg(["sum", "count"])
    mh = mh[mh["count"] == 2]
    sh = mh.groupby(level="hour_ts")["sum"].mean().rename("kwh_per_meter").reset_index()
    sh["date"] = sh["hour_ts"].dt.normalize()
    sh["hod"] = sh["hour_ts"].dt.hour
    g = sh.groupby("date")["kwh_per_meter"]
    daily = pd.DataFrame({"mean_hourly": g.mean(), "n_hours": g.size()})
    pk = sh.loc[g.idxmax(), ["date", "hod", "kwh_per_meter"]].set_index("date")
    daily["peak_hour"] = pk["hod"]
    daily["peak_kwh_per_meter"] = pk["kwh_per_meter"]
    daily = daily[daily["n_hours"] == 24].copy()
    daily["load_factor"] = daily["mean_hourly"] / daily["peak_kwh_per_meter"]
    thr = daily["peak_kwh_per_meter"].quantile(PEAK_DAY_QUANTILE)
    n_peak = int((daily["peak_kwh_per_meter"] >= thr).sum())
    daily = daily.reset_index()
    daily["date"] = daily["date"].dt.date.astype(str)
    return daily[["date", "peak_hour", "peak_kwh_per_meter", "mean_hourly", "load_factor"]], float(thr), n_peak, rows_in


# ---------------------------------------------------------------------------
# İş yükü: Spark
# ---------------------------------------------------------------------------
def run_spark(spark, path: Path, fmt: str):
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    from src.ogrenci3_aggregation.s06b_benchmark import read_subset   # Öğrenci 3'ün okuma fonksiyonu (sabit şema)
    df = read_subset(spark, path.parent.parent.parent, path.parent.name, fmt).select("meter_id", "ts", "kwh")
    base = (df.where(F.col("kwh").isNotNull() & ~F.col("meter_id").isin(EXCLUDE_METERS))
            .dropDuplicates(["meter_id", "ts"])
            .withColumn("hour_ts", F.date_trunc("hour", "ts")))
    mh = (base.groupBy("meter_id", "hour_ts").agg(F.sum("kwh").alias("kwh"), F.count("*").alias("n"))
          .where("n = 2"))
    sh = (mh.groupBy("hour_ts").agg(F.avg("kwh").alias("kwh_per_meter"))
          .withColumn("date", F.to_date("hour_ts")).withColumn("hod", F.hour("hour_ts")))
    w = Window.partitionBy("date").orderBy(F.desc("kwh_per_meter"))
    pk = (sh.withColumn("rk", F.row_number().over(w)).where("rk = 1")
          .select("date", F.col("hod").alias("peak_hour"), F.col("kwh_per_meter").alias("peak_kwh_per_meter")))
    daily = (sh.groupBy("date").agg(F.avg("kwh_per_meter").alias("mean_hourly"), F.count("*").alias("n_hours"))
             .where("n_hours = 24").join(pk, "date")
             .withColumn("load_factor", F.col("mean_hourly") / F.col("peak_kwh_per_meter"))
             .withColumn("date", F.col("date").cast("string"))).cache()
    thr = daily.select(F.percentile_approx("peak_kwh_per_meter", PEAK_DAY_QUANTILE, 100000)).first()[0]
    n_peak = daily.where(F.col("peak_kwh_per_meter") >= thr).count()
    out = daily.select("date", "peak_hour", "peak_kwh_per_meter", "mean_hourly", "load_factor").toPandas()
    daily.unpersist()
    return out, float(thr), int(n_peak), None


# ---------------------------------------------------------------------------
# İşçi süreç: tek (motor, boyut, format)
# ---------------------------------------------------------------------------
def worker(engine: str, data: Path, size: str, fmt: str, repeats: int) -> dict:
    path = data / "subsets" / size / fmt
    res = {"engine": engine, "size": size, "format": fmt, "rows": SUBSET_SIZES[size]}
    with PeakRSS() as mem:
        spark = None
        if engine == "spark":
            t0 = time.perf_counter()
            from src.common.spark_session import get_spark
            spark = get_spark(f"ogrenci5-perf-{size}-{fmt}")
            spark.range(1).count()
            res["startup_s"] = round(time.perf_counter() - t0, 3)
        times = []
        for i in range(repeats + 1):   # ilk tur "soğuk"
            t0 = time.perf_counter()
            daily, thr, n_peak, _ = (run_spark(spark, path, fmt) if spark else run_pandas(path, fmt))
            times.append(round(time.perf_counter() - t0, 3))
        if spark:
            spark.stop()
    res.update({"cold_s": times[0], "runs_s": times[1:], "median_s": round(statistics.median(times[1:]), 3),
                "peak_rss_mb": mem.mb, "days": len(daily), "peak_day_threshold": round(thr, 5),
                "peak_days": n_peak})
    res["rows_per_s"] = round(res["rows"] / res["median_s"])
    out = OUT_DIR / "perf"
    out.mkdir(parents=True, exist_ok=True)
    daily.sort_values("date").to_csv(out / f"{engine}_{size}_{fmt}.csv", index=False)
    return res


# ---------------------------------------------------------------------------
# Karşılaştırma ve grafik
# ---------------------------------------------------------------------------
def compare_results(sizes, formats) -> dict:
    """pandas ve Spark aynı günlük pik sonuçlarını mı verdi?"""
    import pandas as pd
    out = {}
    for s in sizes:
        for f in formats:
            a, b = OUT_DIR / "perf" / f"pandas_{s}_{f}.csv", OUT_DIR / "perf" / f"spark_{s}_{f}.csv"
            if not (a.exists() and b.exists()):
                continue
            m = pd.read_csv(a).merge(pd.read_csv(b), on="date", suffixes=("_pd", "_sp"))
            out[f"{s}|{f}"] = {
                "days_pandas": int(len(pd.read_csv(a))), "days_spark": int(len(pd.read_csv(b))), "days_matched": int(len(m)),
                "same_peak_hour_share": round(float((m.peak_hour_pd == m.peak_hour_sp).mean()), 4) if len(m) else None,
                "max_abs_diff_peak_kwh": float((m.peak_kwh_per_meter_pd - m.peak_kwh_per_meter_sp).abs().max()) if len(m) else None}
    return out


def figure(rows: list[dict]) -> str:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import pandas as pd
    from src.ogrenci1_veri_hazirlama import plot_style
    plot_style.apply()
    d = pd.DataFrame(rows)
    C = plot_style.SERIES
    style = {("pandas", "csv"): (C[1], "--", "o"), ("pandas", "parquet"): (C[1], "-", "o"),
             ("spark", "csv"): (C[0], "--", "s"), ("spark", "parquet"): (C[0], "-", "s")}
    fig, axes = plt.subplots(1, 2, figsize=(11, 4))
    for (e, f), g in d.groupby(["engine", "format"]):
        g = g.sort_values("rows")
        col, ls, mk = style[(e, f)]
        label = f"{'Spark' if e == 'spark' else 'pandas'} · {f.upper() if f == 'csv' else 'Parquet'}"
        axes[0].plot(g.rows, g.median_s, ls=ls, marker=mk, color=col, label=label)
        axes[1].plot(g.rows, g.peak_rss_mb / 1024, ls=ls, marker=mk, color=col, label=label)
    for ax in axes:
        ax.set_xscale("log")
        ax.set_xticks([1e5, 1e6, 5e6]); ax.set_xticklabels(["100K", "1M", "5M"])
        ax.set_xlabel("Satır sayısı")
    axes[0].set_yscale("log"); axes[0].set_ylabel("Süre (sn, medyan)")
    axes[0].set_title("Pik talep sorgusu: süre")
    axes[1].set_ylabel("En yüksek bellek (GB)")
    axes[1].set_title("Pik talep sorgusu: bellek")
    axes[0].legend(fontsize=8)
    fig.tight_layout()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig.savefig(FIG_DIR / "ogr5_performans.png"); plt.close(fig)
    return "ogr5_performans.png"


def environment() -> dict:
    import psutil
    env = {"python": platform.python_version(), "machine": platform.platform(),
           "cpu_count": os.cpu_count(), "ram_gb": round(psutil.virtual_memory().total / 2**30, 1),
           "spark_cores": os.environ.get("EBV_SPARK_CORES", "*"),
           "spark_driver_memory": os.environ.get("EBV_DRIVER_MEMORY", "4g")}
    try:
        import pandas, pyarrow, pyspark
        env.update(pandas=pandas.__version__, pyarrow=pyarrow.__version__, pyspark=pyspark.__version__)
    except Exception:
        pass
    return env


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default=str(ROOT / "data"), help="içinde subsets/ olan klasör (Drive: ebv_data)")
    ap.add_argument("--sizes", nargs="+", default=SIZES)
    ap.add_argument("--formats", nargs="+", default=FORMATS)
    ap.add_argument("--engines", nargs="+", default=ENGINES)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--worker", nargs=3, metavar=("ENGINE", "SIZE", "FORMAT"), help=argparse.SUPPRESS)
    a = ap.parse_args()
    data = Path(a.data)

    if a.worker:
        print("RESULT " + json.dumps(worker(*a.worker[:1], data, a.worker[1], a.worker[2], a.repeats)))
        return

    rows = []
    for size in a.sizes:
        for fmt in a.formats:
            if not (data / "subsets" / size / fmt).exists():
                print(f"[atla] {data / 'subsets' / size / fmt} yok")
                continue
            for eng in a.engines:
                cmd = [sys.executable, "-m", "src.ogrenci5_pik.s08b_performans", "--data", str(data),
                       "--repeats", str(a.repeats), "--worker", eng, size, fmt]
                p = subprocess.run(cmd, capture_output=True, text=True, cwd=str(CODE_ROOT))
                line = [ln for ln in p.stdout.splitlines() if ln.startswith("RESULT ")]
                if p.returncode != 0 or not line:
                    print(f"[HATA] {eng} {size} {fmt}\n{p.stderr[-2000:]}")
                    continue
                r = json.loads(line[0][7:])
                rows.append(r)
                print(f"{eng:>6} {size:>4} {fmt:>7}: medyan {r['median_s']:>7.2f} sn (soğuk {r['cold_s']:.2f})"
                      f" | bellek {r['peak_rss_mb']:>7.0f} MB | {r['rows_per_s']:>10,} satır/sn"
                      + (f" | Spark açılış {r['startup_s']:.1f} sn" if "startup_s" in r else ""))

    import pandas as pd
    if not rows:
        sys.exit("Hiç ölçüm yapılamadı: --data yolunu ve yukarıdaki hataları kontrol edin.")
    d = pd.DataFrame(rows)
    M = {"environment": environment(), "repeats": a.repeats, "results": rows,
         "correctness": compare_results(a.sizes, a.formats)}
    # Spark / pandas oranı (>1: pandas daha yavaş)
    M["speedup_spark_over_pandas"] = {}
    for (s, f), g in d.groupby(["size", "format"]):
        if set(g.engine) >= {"pandas", "spark"}:
            pdv, spv = g[g.engine == "pandas"].iloc[0], g[g.engine == "spark"].iloc[0]
            M["speedup_spark_over_pandas"][f"{s}|{f}"] = {
                "time_pandas_over_spark": round(pdv.median_s / spv.median_s, 2),
                "memory_pandas_over_spark": round(pdv.peak_rss_mb / spv.peak_rss_mb, 2)}
    # Tüm veri (167M satır) için pandas belleği tahmini: en büyük ölçümden doğrusal ölçekleme (kaba tahmin)
    big = d[(d.engine == "pandas")].sort_values("rows").groupby("format").tail(1)
    M["pandas_full_data_estimate"] = {
        r.format: {"from_rows": int(r.rows), "mb_per_million_rows": round(r.peak_rss_mb / (r.rows / 1e6), 1),
                   "estimated_gb_for_167m": round(r.peak_rss_mb / r.rows * FULL_ROWS / 1024, 1)}
        for r in big.itertuples()}
    METRICS_DIR.mkdir(parents=True, exist_ok=True)
    d.drop(columns=["runs_s"]).to_csv(METRICS_DIR / "s08b_performans.csv", index=False)
    M["figures"] = [figure(rows)] if rows else []
    (METRICS_DIR / "s08b_performans.json").write_text(json.dumps(M, indent=2, ensure_ascii=False), encoding="utf-8")

    print("\n=== ÖZET ===")
    print(d[["engine", "size", "format", "median_s", "cold_s", "peak_rss_mb", "rows_per_s"]].to_string(index=False))
    print("\nSpark'a göre pandas süresi / belleği:", json.dumps(M["speedup_spark_over_pandas"], ensure_ascii=False))
    print("Doğruluk:", json.dumps(M["correctness"], ensure_ascii=False))
    print("167M satır için pandas bellek tahmini:", json.dumps(M["pandas_full_data_estimate"], ensure_ascii=False))
    print("Ortam:", json.dumps(M["environment"], ensure_ascii=False))


if __name__ == "__main__":
    main()
