# Öğrenci 3 — Spark ile Tüketim Aggregation'ları: Bulgular

> Otomatik üretildi: 2026-11-28 18:06 · Girdi: Öğrenci 2'nin temiz verisi (`readings_clean.parquet`)
> Bu dosyadaki sayılar `s06_aggregations.py`, `s06b_benchmark.py` ve `s06c_report.py` tarafından doldurulur.

## Özet

- Öğrenci 2'nin temiz verisinden **8 aggregation tablosu** üretildi: abone düzeyinde saatlik / günlük / haftalık,
  sistem düzeyinde saatlik / günlük / haftalık, abone bazlı profil ve ACORN grup özeti.
- Seviyeler arası toplamlar birebir tutarlı (yarım saat = saat = gün = hafta) ve DataFrame API ile Spark SQL aynı sonucu veriyor.
- Sistemin günlük pik saati 17:00–21:00 arasına düşen günlerin oranı **%98.4**; en sık pik saati **19:00** (%44.5).
- Günlük tüketim ile o günün pik yükü arasındaki korelasyon **0.954**: yüksek tüketimli günler aynı zamanda yüksek pikli günler.
  Pik talebin önceden tahmini için güçlü bir işaret (Öğrenci 4 ve 5).
- Abone başı günlük tüketim kışın 13.3 kWh, yazın 8.5 kWh (×1.56).
- Haneler çok farklı: ortalama günlük tüketimde en yüksek / en düşük hane oranı ×37.5.
- 5M satırda 4 aggregation sorgusu Parquet ile 16.6 sn, CSV ile 39.6 sn sürdü (×2.4).

## 1. Girdi ve filtreleme

| Ölçüt | Değer |
|---|---|
| Girdi | Öğrenci 2'nin temiz verisi (`readings_clean.parquet`) |
| Girdi satırı | 8,001,324 |
| Kullanılan satır | 7,931,475 (%99.13) |
| Kullanılan abone | 241 |
| Çıkarılan abone | MAC000037 (Öğrenci 2 §6: okumalarının %97'si kesintisiz sıfır) |

Değer kolonu olarak Öğrenci 2'nin doldurduğu `kwh_clean` kullanıldı ve README'de önerilen `use_for_model = true` filtresi
uygulandı. Bu filtre 1 günden uzun (doldurulmamış) boşlukları ve şüpheli sıfır/donmuş dizileri dışarıda bırakır.

**İki kural bütün tablolarda geçerli:**
1. **Tam gün / tam saat:** Filtre bazı dilimleri çıkardığı için eksik dilimli bir günün toplamı düşük çıkar. Her tabloda
   dilim sayısı (`n_slots`) ve `complete` bayrağı tutuldu. Ortalama ve pik hesapları yalnızca **tam gün (48 dilim)** ve
   **tam saat (2 dilim)** üzerinden yapıldı. Tam abone-gün oranı %99.5.
2. **Abone başı ortalama:** Aktif abone sayısı zamanla değişiyor (Öğrenci 1 §3), sistem toplamı abone sayısıyla birlikte
   artıp azalıyor. Zamanlar arası karşılaştırma `kwh_per_meter` ile yapıldı.

## 2. Aggregation tabloları

| Tablo | Satır başına | Satır | İçerik | Bölümleme |
|---|---|---|---|---|
| `meter_hourly` | abone × saat | 3,966,062 | 2 yarım saatin toplamı, dilim sayısı, doldurulmuş dilim var mı | year, month |
| `meter_daily` | abone × gün | 165,715 | günlük toplam, günün en yüksek yarım saati ve saati, tam gün bayrağı | year |
| `meter_weekly` | abone × hafta | 23,869 | haftalık toplam, tam günlerden normalize haftalık tüketim | — |
| `system_hourly` | saat | 19,547 | toplam, aktif abone, abone başı ortalama (yalnız tam saatler) | — |
| `system_daily` | gün | 814 | toplam, abone başı ortalama, pik saati ve yükü, yük faktörü, dengeli panel bayrağı | — |
| `system_weekly` | hafta | 117 | haftalık toplam, abone başı haftalık tüketim, haftanın en yüksek piki | — |
| `meter_profile` | abone | 241 | ortalama/maks. günlük tüketim, tipik pik saati, oranlar, 24 saatlik profil payları | — |
| `group_summary` | ACORN × mevsim × gün tipi | 53 | ROLLUP ile alt toplamlar dahil ortalamalar | — |

Kullanılan Spark teknikleri:
- `groupBy().agg()`: tüm seviyeler (sum, count, max, avg, `max_by`, `percentile_approx`).
- **Window fonksiyonu** (`row_number` over `partitionBy(date)`): her günün sistem pik saati, her abonenin en sık pik saati (mod).
- **pivot**: abone × saat tablosunu 24 kolonlu profile çevirme (`share_h00 … share_h23`).
- **rollup**: ACORN × mevsim × gün tipi alt toplamları tek sorguda.
- **cache**: taban tablo ve sık kullanılan ara tablolar (saatlik, günlük) bir kez hesaplanıp belleğe alındı.
- **Bölümlenmiş Parquet** yazma: büyük tablolar `year`/`month`'a göre; okuyan taraf yalnızca gereken klasörleri okur.

## 3. Doğrulama

| Kontrol | Sonuç |
|---|---|
| Yarım saatlik toplam | 1,752,033.7 kWh |
| Saatlik / günlük / haftalık toplam | 1,752,033.7 / 1,752,033.7 / 1,752,033.7 kWh |
| En büyük göreli fark | 1.7e-13 (✓ tutarlı) |
| DataFrame vs Spark SQL (abone × gün) | 165,715 satır, eksik satır 0, en büyük fark 0.0 kWh |

Kalan fark kayan nokta yuvarlamasından (10⁻¹³ düzeyi); seviyeler arasında kayıp ya da çift sayılan satır yok.

## 4. Saatlik aggregation: gün içi yük profili

- Hafta içi abone başı saatlik yük **19:00**'de en yüksek (0.6737 kWh/saat), **04:00**'te en düşük. Pik/dip oranı ×2.64.
- Hafta sonu pik saati 19:00 (0.688 kWh/saat).

| Mevsim | Pik saati | Pik yük (kWh/abone/saat) | Ortalama günlük (kWh/abone) |
|---|---|---|---|
| Kış | 19:00 | 0.8243 | 13.33 |
| İlkbahar | 20:00 | 0.6558 | 10.64 |
| Yaz | 20:00 | 0.5064 | 8.54 |
| Sonbahar | 19:00 | 0.6862 | 10.36 |

Kışın pik hem daha yüksek hem daha erken, yazın daha geç ve daha düşük. Olası açıklama: kışın hava erken kararıyor,
aydınlatma ve ısıtma akşam yemeği saatiyle çakışıyor. (Saatler GMT; yaz saati uygulanmadığı için yazın yerel saat 1 saat ileridedir.)

![Saatlik mevsim profili](figures/ogr3_saatlik_mevsim.png)

## 5. Günlük aggregation: sistem tüketimi ve günlük pik

- 814 gün (2011-12-07 → 2014-02-27), gün başına medyan 229 aktif abone.
- Abone başı ortalama günlük tüketim **10.97 kWh**; hafta sonu / hafta içi oranı ×1.035.
- **Günün pik saati** en sık 19:00 (%44.5), 20:00 (%27.6), 18:00 (%15.0).
- **Yük faktörü** (gün içi ortalama yük / pik yük) ortalama 0.657: pik, ortalama yükün yaklaşık 1.5 katı.
  Mevsime göre: Kış 0.657, İlkbahar 0.661, Yaz 0.688, Sonbahar 0.62.
- Günlük tüketim ile günlük pik yükü arasındaki korelasyon **0.954**.

![Sistem günlük](figures/ogr3_sistem_gunluk.png)

**Dengeli panel.** İlk aylarda az abone aktif olduğu için abone başı ortalama oynak (grafikte gri alan). Bu dönemde birkaç
yüksek tüketimli hane ortalamayı yukarı çekebiliyor: tüm günlere bakıldığında en yüksek 10 pik gününün hepsi bu döneme
düşüyor (48 abone civarı). Bu yüzden `system_daily` tablosuna Öğrenci 1'in tanımıyla
`stable_panel` bayrağı eklendi (aktif abone sayısı zirvenin %90'ı ve üstü: **2012-05-25 → 2014-02-27**, 641 gün).
Pik karşılaştırmaları bu bayrakla yapılmalı.

**Dengeli panelde en yüksek pikli 10 gün:**

| Tarih | Pik saati | Pik yük (kWh/abone/saat) | Günlük tüketim (kWh/abone) | Aktif abone |
|---|---|---|---|---|
| 2013-01-20 | 19:00 | 1.0271 | 16.553 | 236 |
| 2013-01-18 | 18:00 | 0.9879 | 15.706 | 236 |
| 2013-01-21 | 19:00 | 0.9645 | 15.618 | 236 |
| 2013-01-13 | 20:00 | 0.9449 | 14.172 | 237 |
| 2013-02-24 | 19:00 | 0.9414 | 14.535 | 234 |
| 2013-01-19 | 18:00 | 0.9409 | 16.403 | 236 |
| 2013-02-11 | 19:00 | 0.9375 | 14.715 | 236 |
| 2013-01-17 | 19:00 | 0.9361 | 14.751 | 236 |
| 2012-12-12 | 19:00 | 0.9359 | 15.04 | 237 |
| 2013-01-25 | 19:00 | 0.9327 | 14.805 | 236 |

En yüksek pikler kış aylarında (2012-12, 2013-01, 2013-02) ve neredeyse hepsi yüksek günlük tüketimli günler.

![Pik saati dağılımı](figures/ogr3_pik_saati.png)

## 6. Haftalık aggregation

- 117 hafta; 115 tanesi tam (7 gün), 90 tanesi tamamen dengeli panel döneminde.
  Hafta Pazartesi başlıyor (`date_trunc('week')`).
- Dengeli panelde abone başı haftalık tüketimin en yüksek olduğu hafta 2013-01-14, en düşük olduğu hafta
  2013-08-19 (×1.92).
- Haftalık seviyede gün içi ve günden güne oynamalar sönüyor; mevsimsel eğilim ve gruplar arası fark net görünüyor.
- Dengeli panel haftalarında Affluent grubu her hafta en çok tüketen grup.
  Affluent > Comfortable > Adversity sıralamasının tam korunduğu hafta oranı %98.
  Affluent her hafta en üstte; sıralamanın bozulduğu haftalarda yer değiştiren gruplar Comfortable ile Adversity.

![Haftalık ACORN](figures/ogr3_haftalik_acorn.png)

## 7. Abone bazlı profil (`meter_profile`)

Her abone için tek satır: kaç tam gün ölçüldüğü, ortalama / standart sapma / maksimum / %95'lik günlük tüketim, en yüksek
yarım saat, hafta sonu / hafta içi ve kış / yaz oranları, tipik pik saati ve bu saatin günlerin ne kadarında pik olduğu,
yük faktörü, gece (00–06) ve akşam (17–22) payı ile 24 saatlik normalize profil (`share_h00 … share_h23`).

- Ortalama günlük tüketim: %5'lik dilim 2.8 kWh, medyan **8.62 kWh**, %95'lik dilim 26.38 kWh.
- Medyan hane: hafta sonu / hafta içi ×1.025, kış / yaz ×1.316,
  yük faktörü 0.58. Tüketimin akşam 17–22 payı %30, gece 00–06 payı %14.
- **Tipik pik saati:** 241 aboneden 144 tanesi (%60) en sık akşam 17–21 arasında,
  36 tanesi sabah 06–10 arasında pik yapıyor. Geri kalanların piki gün içine ya da geceye dağılıyor
  (gece ısıtıcısı, vardiyalı çalışma gibi farklı yaşam düzenleri). Sistem pikinin akşam olması, abonelerin çoğunun
  akşam pik yapmasından geliyor; ama her hane aynı değil. Öğrenci 4'ün kullanıcı profili sınıflandırması için bu çeşitlilik önemli.

| ACORN grubu | Abone | Ortalama günlük tüketim (kWh) |
|---|---|---|
| Affluent | 114 | 12.52 |
| Comfortable | 59 | 9.54 |
| Adversity | 67 | 8.25 |
| ACORN-U | 1 | 14.33 |

![Abone profili](figures/ogr3_abone_profil.png)

## 8. Grup özeti (ROLLUP)

`rollup(acorn_grouped, season, is_weekend)` tek sorguda tüm alt toplamları üretir. Aşağıda mevsim kırılımı (gün tipi
toplanmış) gösteriliyor; tablonun tamamı `group_summary` içinde.

| ACORN grubu | Kış | İlkbahar | Yaz | Sonbahar | Tüm yıl |
|---|---|---|---|---|---|
| Affluent | 15.71 | 12.22 | 9.69 | 12.27 | 12.51 |
| Comfortable | 10.77 | 9.27 | 8.19 | 9.18 | 9.37 |
| Adversity | 10.00 | 8.47 | 6.86 | 8.12 | 8.39 |
| **Tümü** | | | | | **10.61** |

Değerler abone-gün başına ortalama günlük tüketim (kWh).

## 9. Performans ölçümleri

**Ortam:** Spark 3.5.3, `local[*]` (4 çekirdek), sürücü belleği 4g,
`shuffle.partitions=16`, AQE=true. Her ölçüm 3 kez tekrarlandı, **medyan** verildi.
Girdi: Öğrenci 1'in iç içe alt kümeleri (100K ⊂ 1M ⊂ 5M). İş yükü 4 sorgu: abone×saat, abone×gün, abone×hafta,
sistem×gün. Her sorgu Spark'ın `noop` hedefine yazılarak tamamen çalıştırıldı (diske yazma süresi ölçüme girmez).

### 9.1 Veri boyutu × format × API (cache yok)

| Boyut | Satır | CSV boyutu | Parquet boyutu | CSV · DataFrame | CSV · SQL | Parquet · DataFrame | Parquet · SQL | CSV / Parquet |
|---|---|---|---|---|---|---|---|---|
| 100K | 100,000 | 9.4 MB | 0.5 MB | 2.27 sn | 2.15 sn | 1.45 sn | 1.48 sn | ×1.6 |
| 1M | 1,000,000 | 94.2 MB | 4.7 MB | 8.30 sn | 8.61 sn | 3.90 sn | 3.94 sn | ×2.1 |
| 5M | 5,000,000 | 471.2 MB | 19.9 MB | 39.57 sn | 43.89 sn | 16.64 sn | 15.31 sn | ×2.4 |

- **Ölçeklenme:** Veri 50× büyüdüğünde süre Parquet'te 11.5×, CSV'de 17.5× arttı.
  Satır/sn Parquet'te 69,156 → 300,391. Süre veriyle doğrusal artmıyor, çünkü Spark her işte veri boyutundan
  bağımsız sabit bir maliyet öder (plan oluşturma, görev dağıtma). Küçük veride bu maliyet baskındır, veri büyüdükçe
  sabit maliyet daha çok satıra bölünür (Öğrenci 2 §8 ile aynı gözlem).
- **CSV vs Parquet:** Parquet her boyutta daha hızlı; fark büyük veride daha belirgin. Sebepleri: Parquet kolon bazlı olduğu
  için sorgunun kullanmadığı kolonlar hiç okunmaz, veri sıkıştırılmış olduğu için diskten 24× daha az byte okunur,
  ve tipler dosyada saklı olduğu için metinden sayıya/tarihe dönüştürme (parse) maliyeti yoktur.
- **DataFrame vs SQL:** Çoğu durumda süreler birbirine yakın. Tüm tekrarlarda tutarlı fark görülen durumlar: 5M CSV'de SQL %11 yavaş. İki yolun fiziksel planı birebir aynı olduğu için (§9.4) bu farkın sorgu planından değil, ölçüm sırası ve JVM bellek/çöp toplama durumu gibi etkenlerden kaynaklanması muhtemel; bu ayrıca doğrulanmadı. Pratikte iki API eşdeğer kabul edilebilir.

![Benchmark](figures/ogr3_benchmark.png)

### 9.2 Cache etkisi

4 sorgunun hepsi aynı yarım saatlik taban tablodan (okuma + filtre + takvim kolonları) türetiliyor. Cache yoksa her sorgu bu tabloyu kaynaktan baştan üretir; cache varsa bir kez belleğe alınır.

| Boyut | Format | Cache yok | Cache var (doldurma dahil) | Cache doldurma | Toplam hızlanma | Yalnız sorgular hızlanma |
|---|---|---|---|---|---|---|
| 100K | CSV | 1.91 sn | 2.40 sn | 1.32 sn | ×0.8 | ×1.54 |
| 100K | PARQUET | 1.42 sn | 1.45 sn | 0.73 sn | ×0.98 | ×1.8 |
| 1M | CSV | 7.77 sn | 5.10 sn | 3.66 sn | ×1.52 | ×5.23 |
| 1M | PARQUET | 3.79 sn | 4.24 sn | 2.78 sn | ×0.89 | ×2.46 |
| 5M | CSV | 36.56 sn | 23.18 sn | 17.93 sn | ×1.58 | ×6.64 |
| 5M | PARQUET | 16.73 sn | 17.36 sn | 11.95 sn | ×0.96 | ×3.26 |

- **Cache bir kez doldurulduktan sonra** sorgular 5M CSV'de ×6.64, Parquet'te ×3.26 hızlandı.
- **Doldurma maliyeti dahil** toplam hızlanma CSV'de ×1.58, Parquet'te ×0.96. Cache'in kazancı kaynağı yeniden okumanın ne kadar pahalı olduğuna bağlı: CSV'yi her seferinde metinden ayrıştırmak pahalı olduğu için cache CSV'de daha çok işe yarar. Parquet zaten hızlı okunduğundan cache'i doldurmanın maliyeti kazancın önüne geçebilir; özellikle küçük veride.
- **Sonuç:** Aynı tablo üzerinde birden çok aggregation çalıştırılacaksa ve kaynak pahalıysa cache kullanılmalı. `s06_aggregations.py` bu yüzden taban tabloyu ve ara tabloları (saatlik, günlük) cache'ler.

### 9.3 Shuffle partition sayısı (5M Parquet)

| `spark.sql.shuffle.partitions` | 4 | 16 | 64 | 200 |
|---|---|---|---|---|
| Süre (sn) | 13.93 | 16.82 | 16.56 | 17.03 |

En hızlı değer **4** (makinede 4 çekirdek var). groupBy veriyi anahtara göre karıştırır (shuffle) ve sonucu
bu sayıda parçaya böler; her parça bir görevdir. Parça sayısı çekirdek sayısından azsa çekirdekler boş kalır, çok fazlaysa
(Spark varsayılanı 200) her görevin başlatma maliyeti toplam süreye eklenir. Bu boyuttaki veride aggregation sonrası tablolar
küçük olduğu için çekirdek sayısına eşit parça sayısı en iyi sonucu verdi.
En hızlı ile en yavaş arasındaki fark 1.22× ile sınırlı, çünkü AQE açık ve Spark çalışma anında küçük
parçaları birleştiriyor. Pratik sonuç: yerel modda partition sayısını çekirdek sayısına yakın tutmak (Colab'da 2, bu makinede 4)
varsayılan 200'den iyidir; ekip ayarı `EBV_SHUFFLE_PARTITIONS` ile değiştirilebilir.

![Cache ve partition](figures/ogr3_cache_partition.png)

### 9.4 DataFrame API ve Spark SQL aynı mı?

| Sorgu | Sonuç aynı | Fiziksel plan aynı | Plan operatörleri |
|---|---|---|---|
| Q1_meter_hourly | ✓ | ✓ | `HashAggregate → Exchange → HashAggregate → HashAggregate → Exchange → HashAggregate → Filter → FileScan → Filter → Filter → Filter` |
| Q2_meter_daily | ✓ | ✓ | `HashAggregate → Exchange → HashAggregate → HashAggregate → Exchange → HashAggregate → Filter → FileScan → Filter → Filter → Filter` |
| Q3_meter_weekly | ✓ | ✓ | `HashAggregate → Exchange → HashAggregate → HashAggregate → Exchange → HashAggregate → HashAggregate → Exchange → HashAggregate → Filter → FileScan → Filter → Filter → Filter` |
| Q4_system_daily | ✓ | ✓ | `HashAggregate → Exchange → HashAggregate → Project → Filter → HashAggregate → Exchange → HashAggregate → HashAggregate → Exchange → HashAggregate → Filter → FileScan → Filter → Filter → Filter` |

Operatörler plan ağacında yukarıdan aşağı sırayla (veri aşağıdan yukarı akar). FileScan'in hemen üstündeki HashAggregate → Exchange → HashAggregate üçlüsü, ham alt kümelerdeki tekrar eden satırları atan `dropDuplicates` adımı; her `Exchange` bir shuffle demek.

İki yazım biçimi de aynı sonucu ve aynı fiziksel planı üretiyor. Seçim performansa değil okunabilirliğe göre yapılabilir: bu projede ana kod DataFrame API ile yazıldı (fonksiyonlara bölmek ve test etmek kolay), SQL karşılıkları doğrulama için tutuldu.

## 10. Ekip için çıktılar

Tablolar Drive'da `ogrenci3_cikti/agg/` altında Parquet olarak. Küçük tabloların CSV kopyası hem Drive'da (`ogrenci3_cikti/csv/`) hem repoda (`metrics/s06_system_daily.csv`, `s06_system_weekly.csv`, `s06_meter_profile.csv`, `s06_group_summary.csv`); dashboard için Drive'a gerek yok.

| Kim | Ne için | Tablo |
|---|---|---|
| Öğrenci 4 | Tüketim tahmini (saatlik / günlük seri, gecikme öznitelikleri) | `meter_hourly`, `meter_daily` (`complete = true`) |
| Öğrenci 4 | Kullanıcı profili sınıflandırma / kümeleme | `meter_profile` (`share_h00…h23`, oranlar, `acorn_grouped` etiketi) |
| Öğrenci 5 | Pik talep analizi | `system_daily` (`peak_hour`, `peak_kwh_per_meter`, `load_factor`, `stable_panel`), `system_hourly` |
| Öğrenci 5 | Dashboard | `system_daily.csv`, `system_weekly.csv`, `meter_profile.csv`, `group_summary.csv` |
| Öğrenci 5 | Performans karşılaştırması | `metrics/s06b_benchmark.json` |

```python
from pyspark.sql import functions as F
AGG = "/content/drive/MyDrive/ogrenci3_cikti/agg"
daily = spark.read.parquet(f"{AGG}/meter_daily.parquet").where("complete")
peaks = spark.read.parquet(f"{AGG}/system_daily.parquet").where("stable_panel")
profile = spark.read.parquet(f"{AGG}/meter_profile.parquet")
```

**Kolon notları:** saatler GMT (Öğrenci 1 tasarım kararı 4). `kwh` saatlik tabloda kWh/saat, yani o saatin ortalama kW'ı.
`peak_kwh_per_meter` günün en yüksek **saatlik** abone başı yükü. `load_factor` = ortalama yük / pik yük.

## 11. Sınırlamalar

- Örneklem Öğrenci 1'in 242 abonelik kesiti; hepsi Std tarifede ve rastgele seçilmedi (README). Tarife karşılaştırması yapılamaz.
- `use_for_model` filtresi uzun boşlukları dışarıda bıraktığı için bazı abone-günler eksik. Ortalama ve pik hesapları
  yalnızca tam günlerle yapıldı; toplamlar (sum) eksik günleri de içerir.
- Performans ölçümleri tek makinede yerel modda (`local[*]`) yapıldı. Süreler makineye bağlı; anlamlı olan aynı makinedeki
  oranlar (CSV/Parquet, cache/cache'siz, boyutlar arası).
