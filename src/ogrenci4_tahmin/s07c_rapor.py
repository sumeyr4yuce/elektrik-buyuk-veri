"""
Öğrenci 4 (3/3) — Bulgular raporu ve özet grafikler (metrik dosyalarından; Spark gerekmez).

Girdi : metrics/s07a_clusters.json, metrics/s07b_tahmin.json, metrics/s07b_gunluk_pik.csv
Çıktı : docs/ogrenci4_bulgular.md, docs/figures/ogr4_gunluk_pik.png, ogr4_egitim_boyutu.png

Çalıştırma:
    python -m src.ogrenci4_tahmin.s07c_rapor
"""
from __future__ import annotations

import json
from datetime import datetime

import matplotlib.pyplot as plt
import pandas as pd

from src.common.config import DOCS_DIR, FIG_DIR, METRICS_DIR
from src.ogrenci1_veri_hazirlama import plot_style
from src.ogrenci4_tahmin.common import TEST_START, TRAIN_START

ONEM_TR = {"son7gun_ort": "Son 7 gün aynı saat ort.", "saat": "Saat", "dun_ayni_saat": "Dün aynı saat",
           "gecen_hafta_ayni_saat": "Geçen hafta aynı saat", "ay": "Ay", "gun": "Haftanın günü"}


def pct(x, n=1):
    return f"%{100 * x:.{n}f}"


def figures(T: dict, gp: pd.DataFrame):
    S = plot_style.SERIES
    gp = gp.copy(); gp["date"] = pd.to_datetime(gp["date"])
    fig, ax = plt.subplots(figsize=(10, 3.8))
    ax.plot(gp.date, gp.gercek, color=plot_style.INK, lw=1.5, label="Gerçek")
    ax.plot(gp.date, gp.model, color=S[0], lw=1.5, label="Model (GBT)")
    ax.plot(gp.date, gp.dun, color=S[1], lw=1, alpha=0.7, label="Basit tahmin: dün aynı saat")
    ax.set_ylabel("Günlük pik (kWh / abone / saat)")
    ax.set_title("Test dönemi (6 ay): sistemin günlük pik yükü, gerçek ve bir gün önceden tahmin")
    ax.legend(loc="upper left", fontsize=8)
    fig.tight_layout(); fig.savefig(FIG_DIR / "ogr4_gunluk_pik.png"); plt.close(fig)

    b = pd.DataFrame(T["boyut_deneyi"])
    fig, ax = plt.subplots(1, 2, figsize=(10, 3.4))
    ax[0].plot(b.egitim_satir, b.sure_sn, marker="o", color=S[0])
    ax[0].set_xscale("log"); ax[0].set_xlabel("Eğitim satırı (log)"); ax[0].set_ylabel("Eğitim süresi (sn)")
    ax[0].set_title("Eğitim süresi")
    ax[1].plot(b.egitim_satir, b.test_mae, marker="o", color=S[0], label="Model (GBT)")
    ax[1].axhline(T["sonuc"]["tum_saatler"]["dun_ayni_saat_mae"], color=S[1], ls="--", lw=1,
                  label="Basit tahmin: dün aynı saat")
    ax[1].set_xscale("log"); ax[1].set_xlabel("Eğitim satırı (log)"); ax[1].set_ylabel("Test MAE (kWh)")
    ax[1].set_title("Test hatası (hane × saat)"); ax[1].legend(fontsize=8)
    fig.tight_layout(); fig.savefig(FIG_DIR / "ogr4_egitim_boyutu.png"); plt.close(fig)


def main():
    plot_style.apply()
    K = json.loads((METRICS_DIR / "s07a_clusters.json").read_text())
    T = json.loads((METRICS_DIR / "s07b_tahmin.json").read_text())
    gp = pd.read_csv(METRICS_DIR / "s07b_gunluk_pik.csv")
    figures(T, gp)

    r, g = T["sonuc"], T["gunluk_pik"]
    gm, gd = g["model"], g["dun_ayni_saat"]
    b = T["boyut_deneyi"]
    onem = sorted(T["oznitelik_onemi"].items(), key=lambda kv: -kv[1])
    ct = pd.DataFrame(K["acorn_crosstab"]).pivot_table(index="cluster_name", columns="acorn_grouped",
                                                        values="count", fill_value=0)
    ct = ct[[c for c in ["Affluent", "Comfortable", "Adversity"] if c in ct.columns]]
    ct_pct = (100 * ct / ct.sum(axis=0)).round(0).astype(int)
    order = [c["name"] for c in K["clusters"]]
    ct_pct = ct_pct.reindex(order)

    md = f"""# Öğrenci 4 — Pik Talep Tahmini ve Hane Profilleri: Bulgular

> Otomatik üretildi: {datetime.now():%Y-%m-%d %H:%M} · Girdi: Öğrenci 3'ün aggregation tabloları (`meter_hourly`, `meter_profile`)
> Bu dosyadaki sayılar `s07a_kumeleme.py`, `s07b_tahmin.py` ve `s07c_rapor.py` tarafından doldurulur.

## Özet: araştırma sorusunun cevabı

**Evet, pik talep bir gün önceden tahmin edilebiliyor.** Test döneminin {g['gun_sayisi']} gününde sistemin ertesi günkü pik yükü
ortalama **%{gm['pik_hata_yuzde']:.1f}** hatayla tahmin edildi; pik saati günlerin **{pct(gm['pik_saati_1saat_icinde'], 0)}**'inde
gerçek saatin ±1 saat içinde, {pct(gm['pik_saati_tam_isabet'], 0)}'ünde tam isabetli.

Ama tahmin edilebilirliğin çoğu serinin kendisinden geliyor: "yarın = dün aynı saat" diyen basit tahmin bile pik yükünü
%{gd['pik_hata_yuzde']:.1f} hatayla buluyor. Model (Spark MLlib GBT) bunun üstüne:
- hane × saat düzeyinde hatayı **{pct(r['tum_saatler']['iyilesme'])}**, akşam pikinde (17–21 GMT) **{pct(r['aksam_17_21']['iyilesme'])}** azaltıyor,
- sistem pik saatinin tam isabet oranını yükseltiyor: {pct(gd['pik_saati_tam_isabet'], 0)} → **{pct(gm['pik_saati_tam_isabet'], 0)}**,
- sistem pik yükü hatasını düşürüyor: %{gd['pik_hata_yuzde']:.1f} → %{gm['pik_hata_yuzde']:.1f} (küçük ama tutarlı).

Ayrıca hane profilleri kümelendi: haneler **{K['final_k']} tüketim tipine** ayrılıyor; en farklı grup gece ısıtması yapan
{K['clusters'][-1]['meters']} hane.

## 1. Kurgu: gün öncesi tahmin

| Adım | Seçim | Neden |
|---|---|---|
| Satır | hane × saat (`meter_hourly`, yalnız tam saatler) | {T['egitim_baslangic']} sonrası {b[-1]['egitim_satir']:,} eğitim satırı: model büyük veriyle eğitilir. Sistem düzeyindeki ~640 günlük seri tek başına çok küçük olurdu. |
| Hedef | o saatin tüketimi (kWh) | Hane tahminleri saat saat toplanınca sistemin yük eğrisi, onun en yüksek noktası da tahmin edilen pik olur. |
| Öznitelikler | dün aynı saat, geçen hafta aynı saat, son 7 gün aynı saat ortalaması, saat, haftanın günü, ay | Hepsi tahmin anında (dünün sonunda) bilinen bilgiler. Öğrenci 1: 1 günlük otokorelasyon r = 0.95, 1 haftalık r = 0.93. |
| Gecikmeler | zaman damgası kaydırılarak **join** | Bir hanede eksik saat varsa "önceki satır" dün olmayabilir (Öğrenci 1 §2 uyarısı). |
| 7 günlük ortalama | Spark **window**, `rangeBetween(-7 gün, -1 gün)` | Satır sayısına değil zaman aralığına göre; bugünü içermez. |
| Bölme | **zamana göre**: eğitim {TRAIN_START} → {TEST_START} öncesi, test {TEST_START} → 2014-02-27 | Rastgele bölmede model yarını tahmin ederken ertesi günü eğitimde görmüş olurdu. Test bir kışı (en yüksek pikler) içeriyor. |
| Model | `GBTRegressor` (40 ağaç, derinlik 6) | Doğrusal olmayan ilişkileri (saat × mevsim) yakalar, ölçekleme gerektirmez, Spark MLlib'de dağıtık eğitilir. |
| Kıyas | "yarın = dün aynı saat" | Tek başına bir hata sayısı iyi mi kötü mü söylemez; model ancak bu basit kuralı geçiyorsa değerlidir. |

## 2. Hane × saat düzeyi sonuçlar (test dönemi)

| | Model (GBT) MAE | Dün aynı saat MAE | İyileşme |
|---|---|---|---|
| Tüm saatler | {r['tum_saatler']['model_mae']:.4f} kWh | {r['tum_saatler']['dun_ayni_saat_mae']:.4f} kWh | {pct(r['tum_saatler']['iyilesme'])} |
| Akşam piki (17–21 GMT) | {r['aksam_17_21']['model_mae']:.4f} kWh | {r['aksam_17_21']['dun_ayni_saat_mae']:.4f} kWh | {pct(r['aksam_17_21']['iyilesme'])} |

Ortalama saatlik tüketim {r['ortalama_tuketim_kwh']:.3f} kWh olduğundan tek bir hanenin tek bir saati hâlâ zor tahmin ediliyor
(çamaşır makinesi, fırın, su ısıtıcı gibi anlık yükler). Bu gürültü, haneler toplanınca büyük ölçüde birbirini götürüyor;
bu yüzden sistem düzeyindeki hata (§3) çok daha düşük.

**Model en çok neye dayanıyor?**

| Öznitelik | Önem |
|---|---|
""" + "\n".join(f"| {ONEM_TR.get(k, k)} | {pct(v)} |" for k, v in onem) + f"""

Son 7 günün aynı saat ortalaması tek başına önemin {pct(onem[0][1], 0)}'ini taşıyor. Tek bir günün değeri ("dün aynı saat")
o günün tesadüflerini de içerir; 7 günün ortalaması bu gürültüyü süzüp hanenin o saatteki *alışkanlığını* verir.
Model temelde "hanenin bu saatteki alışkanlığı + saatin ve mevsimin düzeltmesi" öğreniyor.

![Öznitelik önemi](figures/ogr4_oznitelik_onem.png)

## 3. Sistem düzeyi: günlük pik ({g['gun_sayisi']} test günü)

Hane tahminleri her saat için ortalanarak sistemin abone başı yük eğrisi elde edildi; her gün için en yüksek saat
"pik yükü", o saat "pik saati" olarak alındı (yalnız 24 saati tam günler).

| | Model (GBT) | Dün aynı saat |
|---|---|---|
| Pik yükü hatası (ortalama, %) | **%{gm['pik_hata_yuzde']:.2f}** | %{gd['pik_hata_yuzde']:.2f} |
| Pik yükü hatası (kWh / abone / saat) | {gm['pik_mae_kwh']:.4f} | {gd['pik_mae_kwh']:.4f} |
| Pik saati tam isabet | **{pct(gm['pik_saati_tam_isabet'])}** | {pct(gd['pik_saati_tam_isabet'])} |
| Pik saati ±1 saat içinde | **{pct(gm['pik_saati_1saat_icinde'])}** | {pct(gd['pik_saati_1saat_icinde'])} |

![Günlük pik](figures/ogr4_gunluk_pik.png)
![Örnek hafta](figures/ogr4_ornek_hafta.png)

**Neden sistem düzeyinde fark küçük?** ~230 hanenin ortalaması alındığında rastgele dalgalanmalar birbirini götürür;
geriye çok düzenli bir günlük döngü kalır (Öğrenci 3: pik saati günlerin %98.4'ünde 17:00–21:00 arası). Böyle bir seride
"dünü tekrarla" zaten güçlü bir tahmindir. Modelin katkısı en çok döngünün *bozulduğu* günlerde görünür: hafta sonu–hafta
içi geçişleri ve soğuk hava dalgaları (örnek haftada 12 Ocak Pazar akşamı piki).

## 4. Deney: eğitim verisi boyutu

| Eğitim satırı | Eğitim süresi (sn) | Satır / sn | Test MAE (kWh) |
|---|---|---|---|
""" + "\n".join(f"| {x['egitim_satir']:,} | {x['sure_sn']} | {x.get('satir_per_sn', round(x['egitim_satir'] / x['sure_sn'])):,} | {x['test_mae']:.4f} |" for x in b) + f"""

- **Doğruluk:** 100K → 1M satırda hata azalıyor ({b[0]['test_mae']:.4f} → {b[1]['test_mae']:.4f}); 1M'den sonra artış yok
  ({b[2]['test_mae']:.4f}). 6 öznitelikli bir model için 1M satır, öğrenilecek örüntüyü görmeye yetiyor. Daha fazla veri ancak
  daha zengin özniteliklerle (sıcaklık, tatil günleri) fayda sağlar.
- **Süre:** 100K → 1M'de veri {b[1]['egitim_satir'] / b[0]['egitim_satir']:.0f} kat büyürken süre yalnızca {b[1]['sure_sn'] / b[0]['sure_sn']:.1f} kat arttı;
  1M → {b[2]['egitim_satir'] / 1e6:.1f}M'de veri {b[2]['egitim_satir'] / b[1]['egitim_satir']:.1f} kat, süre {b[2]['sure_sn'] / b[1]['sure_sn']:.1f} kat arttı. GBT 40 ağacı sırayla kurar
  ve her ağaç Spark'ta ayrı işler başlatır: küçük veride bu sabit maliyet (görev planlama, iş başlatma) baskın, büyük veride
  gerçek hesaplama baskın ve süre veriyle neredeyse doğrusal artıyor. Öğrenci 2 ve 3'ün gözlemiyle aynı.
- **Ölçüm düzeni:** Her örnek eğitimden önce belleğe alındı; ölçümden önce bir ısınma eğitimi yapıldı
  ({T.get('isinma_sn', '?')} sn, ölçüme dahil değil). İlk denemede bu yapılmadığında 100K eğitimi 100 sn sürmüş, 1M'den yavaş
  çıkmıştı; aynı 100K eğitimi üst üste 3 kez çalıştırınca 40 → 27 → 28 sn oldu. İlk eğitim JVM'in kodu derlemesini (JIT)
  ve Spark'ın ilk iş kurulumunu da öder; adil kıyas için bu maliyet ölçümden çıkarılmalı.

![Eğitim boyutu](figures/ogr4_egitim_boyutu.png)

## 5. Hane profilleri (KMeans)

Her hanenin eğitim dönemindeki 24 saatlik ortalama tüketimi, **yerel saate** (Londra, yaz saati dahil) göre hesaplanıp kendi
toplamına bölündü: seviye farkı gider, yalnızca *şekil* kalır. Spark `pivot` ile hane başına 24 kolonlu vektör → MLlib KMeans.

- **İlk tur (k = 2…6):** silhouette en yüksek k = 2 ({K['stage1']['silhouette']['2']}): {K['stage1']['cluster_sizes']['2'][1]} hane geri kalan
  herkesten çok net ayrılıyor. Diğer k'lerde silhouette 0.21–0.25 civarında.
- **İkinci tur:** bu küçük grup ayrılıp kalan {K['stage1']['cluster_sizes']['2'][0]} hane yeniden kümelendi; en iyi k = {K['stage2']['best_k']}
  (silhouette {K['stage2']['silhouette'][str(K['stage2']['best_k'])]}).

| Küme | Hane | Ort. günlük tüketim (kWh) | Gece 00–06 payı | Gündüz 10–17 payı | Akşam 17–22 payı |
|---|---|---|---|---|---|
""" + "\n".join(f"| {c['name']} | {c['meters']} | {c['mean_daily_kwh']:.1f} | {pct(c['night_share'], 0)} | {pct(c['day_share'], 0)} | {pct(c['evening_share'], 0)} |"
                for c in K["clusters"]) + f"""

![Küme profilleri](figures/ogr4_kume_profilleri.png)

**Yorum**
- **Gece ağırlıklı haneler** tüketimlerinin yarısını gece yapıyor ve ortalamadan fazla tüketiyor. Bu, İngiltere'de yaygın
  gece tarifeli elektrikli ısıtmanın (Economy 7, depolamalı ısıtıcı) tipik izi. Sistem pikine katkıları düşük; şebeke açısından
  "iyi" müşteriler.
- Geri kalan hanelerin arasındaki fark zayıf (silhouette {K['stage2']['silhouette'][str(K['stage2']['best_k'])]}): haneler kesin gruplar değil, bir süreklilik
  oluşturuyor. İki uç: gündüz de evde olan, piki erken (18:00) gelen haneler ve gündüz az, akşam geç (20:00–21:00) tüketen haneler.
- **ACORN ile ilişki:** her ACORN grubunun kümelere dağılımı (%):

| Küme | """ + " | ".join(ct_pct.columns) + " |\n|---|" + "---|" * len(ct_pct.columns) + "\n" + \
        "\n".join(f"| {idx} | " + " | ".join(str(v) for v in row.values) + " |" for idx, row in ct_pct.iterrows()) + f"""

  Varlıklı (Affluent) hanelerin çoğu geç akşam, Adversity hanelerinin çoğu gündüz-yüksek kümesinde. Ama her grupta iki tip de
  var: demografi tüketim şeklini *eğilim* olarak etkiliyor, belirlemiyor. Bu, Öğrenci 1'in "gruplar seviyede ayrışıyor, şekilde
  ayrışmıyor" bulgusunu destekliyor.

![Küme ve ACORN](figures/ogr4_kume_acorn.png)

## 6. Sınırlamalar

- **Sıcaklık yok.** Kış piklerini en iyi açıklayacak bilgi hava sıcaklığı; veri setinde hazır değil. Eklenirse özellikle soğuk
  hava dalgalarında hata düşer (Kaggle'daki aynı verinin `weather_hourly_darksky.csv` dosyası, tarih–saat join'i).
- **Gerçek gün öncesi tahmin değil:** öznitelikler dünün gerçek değerleri; sıcaklık tahmini gibi "yarına dair" bilgi kullanılmadı.
- **Örneklem:** 240 hane, hepsi sabit tarifede (README). Sonuçlar tüm Londra'ya genellenmeden önce tam veriyle tekrarlanmalı.
- **Pik saati GMT/yerel:** tahmin GMT saatlerde yapıldı; yaz saati döneminde yerel saat 1 saat ileridedir. Test dönemi büyük
  ölçüde kış (GMT = yerel) olduğu için etkisi küçük.
- **Tek model ayarı:** GBT parametreleri (40 ağaç, derinlik 6) ayarlanmadı; ayrı bir doğrulama dönemiyle denenebilir.
"""
    (DOCS_DIR / "ogrenci4_bulgular.md").write_text(md, encoding="utf-8")
    print("docs/ogrenci4_bulgular.md yazıldı")


if __name__ == "__main__":
    main()
