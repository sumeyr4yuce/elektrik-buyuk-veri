"""
Öğrenci 4 — Ertesi gün saatlik tüketim tahmini (Spark MLlib, Gradient Boosted Trees).

Soru: Yarın her saat ne kadar elektrik tüketilecek, özellikle akşam pikinde?

Adımlar
  1. Veri    : Öğrenci 3'ün meter_hourly tablosu (hane × saat, yalnız tam saatler)
  2. Öznitelik: dün aynı saat, geçen hafta aynı saat, son 7 gün aynı saat ortalaması,
               saat, haftanın günü, ay
  3. Bölme   : ZAMANA göre. Eğitim 2012-05-25 → 2013-08-31, test 2013-09-01 → sonu.
  4. Model   : GBTRegressor
  5. Kıyas   : "yarın = dün aynı saat" basit tahmini. Model bunu geçmezse işe yaramaz.
  6. Sonuç   : MAE (ortalama mutlak hata), tüm saatler ve akşam piki (17-21 GMT) için ayrı;
               sistemin günlük pik yükü (yüzde hata) ve pik saati isabeti;
               3 eğitim boyutunda (100K / 1M / tümü) süre ölçümü; 2 grafik.

Çalıştırma:
    python -m src.ogrenci4_tahmin.s07b_tahmin
"""
from __future__ import annotations

import time

from src.ogrenci4_tahmin.common import AGG_DIR, OUT_DIR, TEST_START, TRAIN_START  # Python ayarı önce
from src.common.spark_session import get_spark
from src.common.config import FIG_DIR, METRICS_DIR, SEED
from src.common.utils import save_metrics

import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.feature import VectorAssembler  # noqa: E402
from pyspark.ml.regression import GBTRegressor  # noqa: E402
from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from src.ogrenci1_veri_hazirlama import plot_style  # noqa: E402

FEATURES = ["dun_ayni_saat", "gecen_hafta_ayni_saat", "son7gun_ort", "saat", "gun", "ay"]
DAY = 86_400


def oznitelikler(spark):
    """Her satır = bir hane, bir saat. Öznitelikler sadece GEÇMİŞTEN gelir."""
    df = (spark.read.parquet(str(AGG_DIR / "meter_hourly.parquet"))
          .where("complete")
          .select("meter_id", "hour_ts", "date", "kwh",
                  F.col("hod").alias("saat"), F.col("dow").alias("gun"), F.col("month").alias("ay"))
          .withColumn("t", F.col("hour_ts").cast("long")))       # saniye cinsinden zaman

    # Dün / geçen hafta aynı saat: zamanı kaydırıp join. (Satır sırasına güvenmiyoruz:
    # bir saat eksikse "önceki satır" dün olmayabilir.)
    dun = df.select("meter_id", (F.col("t") + DAY).alias("t"), F.col("kwh").alias("dun_ayni_saat"))
    hafta = df.select("meter_id", (F.col("t") + 7 * DAY).alias("t"), F.col("kwh").alias("gecen_hafta_ayni_saat"))

    # Son 7 günün aynı saati: zaman aralıklı pencere, bugünü İÇERMEZ (-7 gün ... -1 gün)
    w = Window.partitionBy("meter_id", "saat").orderBy("t").rangeBetween(-7 * DAY, -DAY)

    return (df.join(dun, ["meter_id", "t"]).join(hafta, ["meter_id", "t"])
              .withColumn("son7gun_ort", F.avg("kwh").over(w))
              .where(F.col("date") >= TRAIN_START)
              .dropna(subset=FEATURES))


def mae(df, col):
    return df.agg(F.avg(F.abs(F.col(col) - F.col("kwh")))).first()[0]


def main():
    plot_style.apply()
    spark = get_spark("ogrenci4", driver_memory="8g")
    M = {"egitim_baslangic": TRAIN_START, "test_baslangic": TEST_START, "oznitelikler": FEATURES}

    data = oznitelikler(spark).cache()
    train = data.where(F.col("date") < TEST_START).cache()
    test = data.where(F.col("date") >= TEST_START).cache()
    n_train, n_test = train.count(), test.count()
    print(f"eğitim {n_train:,} satır · test {n_test:,} satır")

    def model_kur():
        return Pipeline(stages=[
            VectorAssembler(inputCols=FEATURES, outputCol="features"),
            GBTRegressor(featuresCol="features", labelCol="kwh", predictionCol="tahmin",
                         maxIter=40, maxDepth=6, seed=SEED)])

    # Deney: 3 eğitim boyutu → süre ve hata.
    # Adil ölçüm için: (1) her örnek ÖNCE belleğe alınır (süreye örnekleme maliyeti girmez),
    # (2) ölçümden önce bir ısınma eğitimi yapılır. İlk denemede ısınmasız 100K eğitimi 100 sn, ısınmış hali
    # ~27 sn sürdü: ilk fit JVM'in kodu derlemesini (JIT) ve Spark'ın ilk iş kurulumunu da ödüyor.
    t0 = time.perf_counter()
    model_kur().fit(train.limit(20_000))
    M["isinma_sn"] = round(time.perf_counter() - t0, 1)
    print(f"  ısınma eğitimi: {M['isinma_sn']} sn (ölçüme dahil değil)")
    deney = []
    for boyut in [100_000, 1_000_000, n_train]:
        tr = train if boyut == n_train else train.sample(fraction=boyut / n_train, seed=SEED).cache()
        satir = tr.count()
        t0 = time.perf_counter()
        model = model_kur().fit(tr)
        sure = round(time.perf_counter() - t0, 1)
        hata = mae(model.transform(test), "tahmin")
        deney.append({"egitim_satir": satir, "sure_sn": sure, "satir_per_sn": round(satir / sure),
                      "test_mae": round(hata, 4)})
        print(f"  {deney[-1]}")
    M["boyut_deneyi"] = deney

    # Son model (tüm eğitim verisi) ile test tahminleri
    pred = model.transform(test).select("meter_id", "hour_ts", "date", "saat", "kwh", "tahmin", "dun_ayni_saat").cache()
    aksam = pred.where(F.col("saat").between(17, 21))   # GMT 17-21: akşam piki
    M["sonuc"] = {
        "tum_saatler": {"model_mae": round(mae(pred, "tahmin"), 4),
                        "dun_ayni_saat_mae": round(mae(pred, "dun_ayni_saat"), 4)},
        "aksam_17_21": {"model_mae": round(mae(aksam, "tahmin"), 4),
                        "dun_ayni_saat_mae": round(mae(aksam, "dun_ayni_saat"), 4)},
        "ortalama_tuketim_kwh": round(pred.agg(F.avg("kwh")).first()[0], 4),
    }
    for k, v in M["sonuc"].items():
        if isinstance(v, dict):
            v["iyilesme"] = round(1 - v["model_mae"] / v["dun_ayni_saat_mae"], 4)
    onem = model.stages[-1].featureImportances.toArray()
    M["oznitelik_onemi"] = {f: round(float(v), 4) for f, v in zip(FEATURES, onem)}

    # Sistem: saat başına abone başı ortalama yük (gerçek / tahmin) → grafik ve günlük pik
    sistem = (pred.groupBy("hour_ts", "date").agg(F.avg("kwh").alias("gercek"), F.avg("tahmin").alias("model"),
                                                    F.avg("dun_ayni_saat").alias("dun"))
              .orderBy("hour_ts").toPandas())
    # Günlük pik: yalnız 24 saati tam olan günler. Her gün için pik YÜKÜ (en yüksek değer) ve pik SAATİ.
    tam = sistem.groupby("date").filter(lambda g: len(g) == 24)
    gunluk = tam.groupby("date")[["gercek", "model", "dun"]].max()
    saat = tam.assign(s=pd.to_datetime(tam.hour_ts).dt.hour).set_index("s").groupby("date")[["gercek", "model", "dun"]].idxmax()
    M["gunluk_pik"] = {"gun_sayisi": int(len(gunluk))}
    for c, ad in [("model", "model"), ("dun", "dun_ayni_saat")]:
        hata = (gunluk[c] - gunluk.gercek).abs()
        fark = (saat[c] - saat.gercek).abs()
        fark = fark.where(fark <= 12, 24 - fark)          # 23:00 ile 00:00 arası 1 saat
        M["gunluk_pik"][ad] = {
            "pik_mae_kwh": round(float(hata.mean()), 4),
            "pik_hata_yuzde": round(float((hata / gunluk.gercek).mean() * 100), 2),   # MAPE
            "pik_saati_tam_isabet": round(float((fark == 0).mean()), 4),
            "pik_saati_1saat_icinde": round(float((fark <= 1).mean()), 4),
        }
    gunluk.reset_index().to_csv(METRICS_DIR / "s07b_gunluk_pik.csv", index=False)

    # Kayıt
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    pred.write.mode("overwrite").parquet(str(OUT_DIR / "tahminler.parquet"))
    sistem.to_csv(METRICS_DIR / "s07b_sistem_saatlik_tahmin.csv", index=False)
    save_metrics(M, METRICS_DIR / "s07b_tahmin.json")

    # Grafik 1: en yüksek pikli günün haftası
    sistem["hour_ts"] = pd.to_datetime(sistem.hour_ts)
    pik_gun = pd.to_datetime(gunluk.gercek.idxmax())
    bas = pik_gun - pd.Timedelta(days=pik_gun.day_of_week)
    h = sistem[(sistem.hour_ts >= bas) & (sistem.hour_ts < bas + pd.Timedelta(days=7))]
    fig, ax = plt.subplots(figsize=(10, 3.8))
    ax.plot(h.hour_ts, h.gercek, color=plot_style.INK, label="Gerçek")
    ax.plot(h.hour_ts, h.model, label="Model (GBT)")
    ax.plot(h.hour_ts, h.dun, lw=1, alpha=0.7, label="Basit tahmin: dün aynı saat")
    ax.set_ylabel("kWh / abone / saat")
    ax.set_title(f"Gerçek ve tahmin edilen yük: {bas:%d.%m.%Y} haftası (testin en yüksek pik günü dahil)")
    ax.legend(loc="upper left", fontsize=8)
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig.tight_layout(); fig.savefig(FIG_DIR / "ogr4_ornek_hafta.png"); plt.close(fig)

    # Grafik 2: öznitelik önemi
    o = pd.Series(M["oznitelik_onemi"]).sort_values()
    fig, ax = plt.subplots(figsize=(7, 3.4))
    ax.barh(o.index, 100 * o.values)
    ax.set_xlabel("Önem (%)"); ax.set_title("Model en çok hangi bilgiye dayanıyor?")
    fig.tight_layout(); fig.savefig(FIG_DIR / "ogr4_oznitelik_onem.png"); plt.close(fig)

    print("\nSONUÇ:", M["sonuc"], "\nGünlük pik:", M["gunluk_pik"], "\nÖnem:", M["oznitelik_onemi"])


if __name__ == "__main__":
    main()
