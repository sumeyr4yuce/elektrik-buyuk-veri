# Öğrenci 5 — Pik Talep Analizi, Performans Karşılaştırması ve Enerji Kullanım Dashboard'u: Bulgular

> Girdi: Öğrenci 3'ün aggregation tabloları (`ogrenci3_cikti/agg`), Öğrenci 4'ün küme merkezleri (`metrics/s07a_cluster_centers.csv`)
> Girdi (performans): Öğrenci 1'in 100K / 1M / 5M alt kümeleri (`ebv_data/subsets`)
> Kod: `src/ogrenci5_pik/s08a_pik_analizi.py`, `src/ogrenci5_pik/s08b_performans.py`, `src/ogrenci5_pik/s08c_dashboard.py` · Notebook: `notebooks/ogrenci5_pik_colab.ipynb`, `notebooks/ogrenci5_performans_colab.ipynb`
> Sayılar: `metrics/s08a_pik.json`, `metrics/s08a_gunluk_pik.csv`, `metrics/s08a_grup_katki.csv`, `metrics/s08a_yuk_suresi.csv`, `metrics/s08b_performans.json`, `metrics/s08b_performans.csv`

## Özet

Öğrenci 3 her günün pik saatini ve yükünü çıkardı, Öğrenci 4 ertesi günün pikini %4,4 hatayla tahmin etti.
Bu bölüm tahmini tekrar etmiyor; **pikin ne olduğunu, ne zaman geldiğini ve kimden kaynaklandığını** inceliyor.

- **Pikler kısa sürüyor:** Abone başı yükün maksimumun %90'ının üstünde olduğu yalnızca **23 saat** var (dengeli paneldeki 15.384 saatin **%0,15**'i).
  Şebeke kapasitesi bu birkaç saate göre kurulduğundan, pik saatindeki küçük bir kaydırma büyük kapasite tasarrufu demek.
- **Pik günleri kışın ve art arda geliyor:** 65 pik gününün (%90 üstü) hepsi Kasım–Nisan arasında; %71'i en az iki günlük dizilerde.
  En uzun dönem **12–28 Ocak 2013 (17 gün)**.
- **İki kış çok farklı:** Kasım–Şubat döneminde 2012-13 kışında **52**, 2013-14 kışında yalnızca **3** pik günü var.
  Haneler ve takvim aynı olduğundan bu fark yalnızca geçmiş tüketime bakarak açıklanamıyor.
- **Pik günleri "herkesin aynı anda" değil, "herkesin daha çok" tüketmesinden oluşuyor:** Hanelerin eşzamanlılık katsayısı pik günlerinde
  0,529, diğer günlerde 0,515; neredeyse aynı. Sistem piki, hanelerin kendi piklerinin toplamının yalnızca **yarısı** kadar.
- **Pike en çok kim yük bindiriyor?** Gün boyu tüketim payına göre bakınca: **geç akşam pikli (20:00)** haneler pik saatinde
  günlük paylarından %8 fazla yük taşıyor; **gece ısıtması** yapan haneler ise günlük paylarının yalnızca %28'i kadar.
  ACORN grupları arasındaki fark büyük ölçüde **seviye farkı** (varlıklı haneler her saatte çok tüketiyor), pike özgü değil.
- **Performans: 5M satıra kadar pandas Spark'tan hızlı, ama tüm veri pandas ile tek makineye sığmıyor.** Aynı pik talep sorgusu Colab'da
  (2 çekirdek, 12,7 GB) 5M satır Parquet'te pandas ile 3,3 sn, Spark ile 21,3 sn sürdü. Veri 50 kat büyüyünce pandas'ın süresi ×31, Spark'ınki
  yalnızca ×5 arttı. pandas'ın bellek kullanımı satır sayısıyla doğru orantılı; tüm veri (167M satır) için **~42-47 GB** gerekirdi.
  İki motor her boyutta **birebir aynı** pik saatlerini ve yüklerini verdi.

## 1. Kurgu

| Adım | Seçim | Neden |
|---|---|---|
| Günler | Öğrenci 3'ün `system_daily` tablosundan **dengeli panel** (`stable_panel`) ve 24 saati tam günler: **641 gün**, 2012-05-25 → 2014-02-27 | Aktif abone sayısının az olduğu ilk aylarda abone başı ortalama oynak (Öğrenci 1 §3, Öğrenci 3 §1). |
| Yük | Abone başı saatlik yük (kWh / abone / saat) | Sistem toplamı abone sayısıyla değişir; abone başı değer zamanlar arası karşılaştırılabilir. |
| Pik günü | Günlük pik yükü, 641 günün **%90'lık dilimi** (0,8442) ve üstü: **65 gün** | Sabit bir eşik yerine verinin kendisinden; "en yüksek %10" anlaşılır bir tanım. |
| Hane tipleri | Her hane Öğrenci 4'ün 3 küme merkezinden en yakınına atandı (aynı profil tanımı: eğitim dönemi, yerel saat, toplamı 1) | Öğrenci 4'ün hane → küme tablosu Drive'a konmadığı için. KMeans'in atama kuralı da en yakın merkez olduğundan sonuç neredeyse aynı: **127 / 106 / 7** hane (Öğrenci 4: 127 / 105 / 8). 1 hane eğitim döneminde 24 saatin hepsini gözlemediği için atanamadı. |
| Saat | GMT (Öğrenci 3 ile aynı) | Yaz aylarında yerel saat 1 saat ileridir; yazın 20:00 GMT pik = 21:00 yerel. |

Kullanılan Spark teknikleri: `percentile_approx` (eşik, yüzdelikler), **window** (`percent_rank` ile yük süresi eğrisi, `row_number` ile en yakın küme,
gün içi paylar için `sum().over(partitionBy(date))`), **broadcast join** (küçük gün ve grup tablolarını 4 milyon satırlık `meter_hourly` ile birleştirme),
`left_semi` join (yalnız dengeli günler / tam günlü haneler), `crossJoin` (hane × küme merkezi uzaklığı).

## 2. Pik günleri ne zaman geliyor?

### 2.1 Mevsim

| Mevsim | Gün | Pik günü | Ort. pik yükü | En yüksek pik | Pik / ortalama | Yük faktörü | Ort. pik saati (GMT) |
|---|---|---|---|---|---|---|---|
| Kış | 176 | **49** | 0,811 | 1,027 | 1,54 | 0,652 | 18,9 |
| İlkbahar | 99 | 10 | 0,669 | 0,901 | 1,52 | 0,660 | 19,5 |
| Yaz | 184 | 0 | 0,518 | 0,672 | 1,46 | 0,688 | 20,0 |
| Sonbahar | 182 | 6 | 0,695 | 0,923 | 1,62 | 0,620 | 18,8 |

Pik günlerinin aylara dağılımı: Ocak 21, Şubat 16, Mart 9, Nisan 1, Kasım 6, Aralık 12; Mayıs–Ekim arası hiç yok.
Kış piki yaz pikinden ortalama **×1,57** yüksek. Pik saati kışın 19:00'da yoğunlaşıyor (176 günün 123'ü), yazın 20:00–21:00 GMT'ye kayıyor:
güneş geç battığı için akşam aydınlatması ve yemek daha geç başlıyor.

![Pik saati mevsime göre](figures/ogr5_pik_saat_mevsim.png)

### 2.2 İki kış karşılaştırması

| Kış (Kasım–Şubat) | Gün | Pik günü | Ort. günlük pik | Ort. günlük tüketim (kWh/abone) |
|---|---|---|---|---|
| 2012-13 | 120 | **52** | 0,840 | 13,07 |
| 2013-14 | 116 | **3** | 0,767 | 11,88 |

Aynı haneler, aynı takvim dönemi, ama ikinci kışta hem günlük tüketim (%9) hem pik (%9) daha düşük ve pik günü neredeyse yok.
Takvim ısı haritasında da görülüyor: koyu renkli günler Aralık 2012 – Mart 2013'te toplanıyor.
Haneler ve takvim dönemi aynı olduğundan bu fark tüketim verisinin kendisinden açıklanamıyor; veri setinde olmayan dış bir etkene
(ör. kışın ne kadar soğuk geçtiğine) işaret ediyor.

![Takvim](figures/ogr5_takvim.png)

### 2.3 Haftanın günü

Ortalama pik yükü günler arasında çok az değişiyor (0,650 – 0,700), ama pik günlerinin **20'si (%31) Pazar** günü;
eşit dağılsaydı %14 olurdu. Pazar akşamı herkes evde ve yemek pişiriliyor; ortalama pik saati de hafta sonu daha erken (19,0 – 19,1).
Haftanın en düşük piki Cuma (0,650).

### 2.4 En yüksek 10 gün

| Tarih | Gün | Pik saati | Pik yükü | Günlük tüketim | Pik / ort. |
|---|---|---|---|---|---|
| 2013-01-20 | Paz | 19 | 1,027 | 16,55 | 1,49 |
| 2013-01-18 | Cum | 18 | 0,988 | 15,71 | 1,51 |
| 2013-01-21 | Pzt | 19 | 0,965 | 15,62 | 1,48 |
| 2013-01-13 | Paz | 20 | 0,945 | 14,17 | 1,60 |
| 2013-02-24 | Paz | 19 | 0,941 | 14,54 | 1,55 |
| 2013-01-19 | Cmt | 18 | 0,941 | 16,40 | 1,38 |
| 2013-02-11 | Pzt | 19 | 0,938 | 14,72 | 1,53 |
| 2013-01-17 | Per | 19 | 0,936 | 14,75 | 1,52 |
| 2012-12-12 | Çar | 19 | 0,936 | 15,04 | 1,49 |
| 2013-01-25 | Cum | 19 | 0,933 | 14,81 | 1,51 |

10 günün 9'u Ocak–Şubat 2013'te; 7'si 13–25 Ocak arasındaki tek bir soğuk dönemde. En yüksek gün (20 Ocak 2013) aynı zamanda en yüksek
günlük tüketimli günlerden biri: Öğrenci 3'ün bulduğu güçlü ilişki (günlük tüketim – pik r = 0,95) burada da görülüyor.

## 3. Pik ne kadar sürüyor? Yük süresi eğrisi

Dengeli paneldeki 15.384 saat, abone başı yüke göre büyükten küçüğe sıralandı.

| Ölçüt | Değer |
|---|---|
| En yüksek saatlik yük | 1,027 kWh / abone |
| Ortalama | 0,437 (maks. / ort. = **×2,35**) |
| Medyan / %90 / %99 | 0,419 / 0,660 / 0,841 |
| Maksimumun %90'ı üstündeki saat | **23 saat (%0,15)** |
| Maksimumun %80'i üstündeki saat | 229 saat (%1,5) |

Eğrinin başı çok dik: en üstteki %1'lik saatlerden sonra yük hızla %80'in altına iniyor.
Yani şebeke kapasitesinin son %10'u yılda yalnızca birkaç akşam saati için gerekiyor. Bu saatlerde tüketimi biraz kaydırmak
(dinamik tarife, akıllı cihazlar) ek kapasite yatırımını erteleyebilir.

![Yük süresi eğrisi](figures/ogr5_yuk_suresi.png)

## 4. Pike kim katkı yapıyor?

### 4.1 Grupların pik saatindeki payı (pik günleri)

Her pik gününde sistemin pik saatindeki hane tüketimleri gruplara göre toplandı. İki endeks:
- **Katkı endeksi** = pik saatindeki enerji payı / hane payı. >1: grup, nüfusundan fazla yük bindiriyor (tüketim seviyesi dahil).
- **Pik / gün oranı** = pik saatindeki enerji payı / gün boyu enerji payı. >1: grup pik saatinde, kendi günlük ağırlığından fazla yük bindiriyor
  (seviye etkisi ayrılmış, yalnızca **zamanlama** kalır).

| Grup | Hane payı | Pik saatinde enerji payı | Gün boyu enerji payı | Katkı endeksi | Pik / gün |
|---|---|---|---|---|---|
| **Öğrenci 4 tüketim tipleri** | | | | | |
| Geç akşam pikli (20:00) | %52,6 | %58,7 | %54,5 | 1,12 | **1,08** |
| Erken akşam pikli, gündüz yüksek (18:00) | %44,4 | %39,4 | %38,6 | 0,89 | 1,02 |
| Gece ağırlıklı (01:00) | %3,0 | %1,9 | %6,8 | 0,64 | **0,28** |
| **ACORN grupları** | | | | | |
| Affluent | %47,2 | %57,7 | %56,5 | **1,22** | 1,02 |
| Comfortable | %25,0 | %22,1 | %21,1 | 0,88 | 1,05 |
| Adversity | %27,3 | %19,6 | %21,8 | **0,72** | 0,90 |
| ACORN-U (1 hane) | %0,4 | %0,6 | %0,5 | 1,49 | 1,18 |

**Okuma:**
- ACORN'a göre ilk bakışta varlıklı (Affluent) haneler pike nüfuslarından %22 fazla yük bindiriyor. Ama gün boyu paylarıyla
  karşılaştırınca oran 1,02: bu haneler pik saatinde *ayrıca* fazla tüketmiyor, **her saatte** fazla tüketiyorlar.
  Öğrenci 1'in bulgusuyla uyumlu: ACORN grupları seviyede ayrışıyor, gün içi şekilleri neredeyse aynı.
- Zamanlamanın gerçek farkı Öğrenci 4'ün tüketim tiplerinde: **geç akşam pikli** haneler pik saatinde günlük paylarından %8 fazla yük taşıyor
  ve pik günlerinde pikin %59'unu oluşturuyor. Pik azaltma programları için hedef grup bunlar.
- **Gece ağırlıklı** 7 hane (muhtemelen gece tarifeli elektrikli ısıtma, Economy 7) günlük tüketimin %6,8'ini yapıyor ama pike yalnızca %1,9 katkı veriyor:
  tüketimin pikten uzağa kaydırılmasının gerçek bir örneği.
- Pik günleri ile tüm günler arasındaki fark küçük (ör. geç akşam pikli 1,08 / 1,08; Adversity 0,90 / 0,92). Pik günlerinde katkı yapısı değişmiyor, yalnızca seviye yükseliyor.

![Grup katkısı](figures/ogr5_grup_katki.png)

### 4.2 Eşzamanlılık katsayısı

Her gün için, o gün 24 saati tam olan haneler (ortalama 229 hane) kullanılarak:

  **Eşzamanlılık katsayısı = sistemin en yüksek saatlik toplamı / hanelerin kendi en yüksek saatlerinin toplamı**

1'e yakın değer herkesin aynı saatte pik yaptığı, küçük değer hanelerin piklerinin farklı saatlere dağıldığı anlamına gelir.

| | Eşzamanlılık katsayısı |
|---|---|
| Tüm günler | **0,517** |
| Pik günleri | 0,529 |
| Diğer günler | 0,515 |
| Kış / İlkbahar / Yaz / Sonbahar | 0,517 / 0,498 / 0,502 / 0,542 |
| Pik yükü ile korelasyon | 0,37 |

Sistem piki, hanelerin kendi piklerinin toplamının yaklaşık **yarısı**. Şebekenin, her hanenin en yüksek yükünü ayrı ayrı karşılayacak kapasiteye
ihtiyacı yok; hanelerin çeşitliliği yükü yarıya indiriyor. Pik günlerinde katsayı yalnızca 0,014 artıyor: pik günlerini yaratan
**eşzamanlılık değil, tüketim seviyesinin yükselmesi.** Grafikte de görülüyor: kış noktaları (mavi) sağa kayıyor ama yukarı çıkmıyor.

![Eşzamanlılık](figures/ogr5_eszamanlilik.png)

### 4.3 Hanenin kendi piki sistem pikiyle çakışıyor mu?

Öğrenci 3'ün `meter_daily` tablosundaki her hanenin günlük en yüksek yarım saati, o günün sistem pik saatiyle karşılaştırıldı.

| | Aynı saat | ±1 saat |
|---|---|---|
| Tüm günler | %9,7 | %25,6 |
| Pik günleri | %10,7 | %28,0 |
| Geç akşam pikli (20:00) | %11,9 | %30,8 |
| Erken akşam pikli (18:00) | %7,7 | %21,0 |
| Gece ağırlıklı (01:00) | %1,7 | %4,3 |

Bir hanenin günlük piki, günlerin yalnızca %10'unda sistem pikiyle aynı saatte. Tek bir hanenin piki çamaşır makinesi, fırın, su ısıtıcı gibi
anlık yüklerle oluşuyor ve günden güne değişiyor (Öğrenci 4 §2'deki hane düzeyi gürültü). Sistem piki ise bu dağınık piklerin değil,
hanelerin akşam saatlerindeki **ortak taban yükünün** toplamı.

## 5. Araştırma sorusuna katkı

*"Büyük ölçekli akıllı sayaç verisinden pik talep önceden tahmin edilebilir mi?"*

Öğrenci 4 cevabın **evet** olduğunu gösterdi. Bu bölüm neden tahmin edilebilir olduğunu açıklıyor:
1. Pik saati çok sabit (kışın günlerin %70'inde 19:00).
2. Pik günleri art arda geliyor (%71'i dizilerde): dünkü durum yarın için güçlü bir işaret. Öğrenci 4'te "son 7 gün" özniteliğinin önemi %73.
3. Pik, hanelerin rastgele eşzamanlılığından değil, tüm hanelerin seviyesinin birlikte yükselmesinden oluşuyor; bu da toplu, düzgün ve tahmin edilebilir bir sinyal.

Tahmini zorlaştıran şey de görülüyor: iki kış arasındaki büyük fark, yalnızca geçmiş tüketimle açıklanamayan bir dış etkene işaret ediyor.

## 6. Performans karşılaştırması: Spark ve pandas

### 6.1 Kurgu

Öğrenci 3 Spark'ı kendi içinde ölçtü (CSV/Parquet, DataFrame/SQL, cache, partition sayısı; `metrics/s06b_benchmark.json`).
Burada büyük veri açısından asıl soru soruluyor: **Spark, tek makinelik klasik araçtan (pandas) hangi koşulda daha iyi?**

| Adım | Seçim |
|---|---|
| İş yükü | Bu bölümün pik talep sorgusu, iki motorda birebir aynı mantıkla: oku → boşları, `MAC000037`'yi ve tekrarları at → hane × saat (yalnız tam saatler) → sistem × saat abone başı yük → her günün pik saati, pik yükü, yük faktörü → %90 pik günü eşiği ve pik günü sayısı |
| Veri | Öğrenci 1'in iç içe alt kümeleri: **100K / 1M / 5M** satır × **CSV / Parquet** (yalnız `meter_id`, `ts`, `kwh` okunur) |
| Ortam | Google Colab: **2 çekirdek, 12,7 GB RAM**, Spark 3.5.3 (`local[*]`, sürücü belleği 8 GB), pandas 2.2.3, pyarrow 23 |
| Süre | Okuma dahil uçtan uca. 1 ısınma ("soğuk") + 3 tekrar, **medyan** raporlandı. Spark oturumunun açılışı ayrı ölçüldü (14-21 sn), sorgu süresine dahil değil. |
| Bellek | Süreç ağacının (Python + Spark'ın Java süreci) en yüksek RSS değeri, 0,05 sn aralıkla örneklendi. Her ölçüm ayrı süreçte. |
| Doğruluk | İki motorun günlük sonuçları tarih tarih karşılaştırıldı. |

### 6.2 Sonuçlar

| Satır | Format | pandas (sn) | Spark (sn) | Spark / pandas | pandas bellek (MB) | Spark bellek (MB) |
|---|---|---|---|---|---|---|
| 100K | CSV | 0,60 | 5,67 | ×9,4 | 154 | 1.747 |
| 100K | Parquet | 0,11 | 4,22 | ×39 | 154 | 1.386 |
| 1M | CSV | 2,79 | 12,36 | ×4,4 | 382 | 2.921 |
| 1M | Parquet | 0,54 | 8,79 | ×16 | 383 | 1.842 |
| 5M | CSV | 16,42 | 45,18 | ×2,8 | 1.426 | 2.978 |
| 5M | Parquet | 3,28 | 21,28 | ×6,5 | 1.285 | 2.987 |

![Performans](figures/ogr5_performans.png)

**Doğruluk:** Her boyutta ve formatta iki motor aynı günleri (715 / 814 / 814 gün) ve aynı pik günü sayısını (72 / 82 / 82) buldu.
Günlerin **%100'ünde pik saati aynı**, pik yükündeki en büyük fark 10⁻¹⁵ kWh (kayan nokta yuvarlaması). Pik günü eşiği 4. ondalıkta
farklı (Spark `percentile_approx` yaklaşık, pandas `quantile` ara değer hesaplıyor) ama pik günü sayısını değiştirmiyor.

### 6.3 Okuma

1. **Bu boyutlarda pandas daha hızlı.** 5M satıra kadar her ölçümde pandas önde. Spark her sorguda veri boyutundan bağımsız sabit bir
   maliyet ödüyor (sorgu planı, görevlere bölme, Java ↔ Python aktarımı); 100K satırda bile ~4 sn. Öğrenci 2 §8'deki gözlemle aynı:
   Spark'ın avantajı küçük veride görünmez.
2. **Ama fark veri büyüdükçe hızla kapanıyor.** Veri 50 kat büyüyünce (100K → 5M, Parquet) pandas'ın süresi **×31**, Spark'ınki yalnızca **×5** arttı.
   Saniyede işlenen satır (Parquet) Spark'ta 24 binden 235 bine, yaklaşık 10 kat artarken pandas'ta 0,9-1,8 milyon arasında kalıyor, belirgin bir artış yok; yani Spark büyük veride sabit maliyetini
   daha çok satıra bölüyor. CSV'de Spark / pandas oranı 9,4 → 4,4 → 2,8'e indi.
3. **Belirleyici olan bellek.** pandas tüm veriyi belleğe alıyor; kullanımı satır sayısıyla birlikte büyüyor (5M satırda 1,3-1,4 GB, milyon satır
   başına ~260-285 MB). Bu oranla tüm LCL verisi (167M satır) için **~42 GB (Parquet) – ~47 GB (CSV)** gerekirdi (5M'den doğrusal kaba tahmin);
   Colab'ın 12,7 GB belleğine sığmaz. Spark'ın belleği ise 5M'de ~3 GB'da düzleşiyor, çünkü veriyi bölüm bölüm işliyor ve sığmayanı diske taşıyabiliyor.
   Öğrenci 1'in Spark ile 8M satırı Colab'da sorunsuz işlemesi de bunu gösteriyor.
4. **Parquet iki motor için de büyük kazanç.** 5M satırda Parquet, CSV'ye göre pandas'ı ×5, Spark'ı ×2,1 hızlandırdı
   (Öğrenci 3: Spark'ta ×2,4). Sütunlu format yalnız gereken 3 kolonu okuyor ve metin ayrıştırma yok.

**Sonuç:** Ödevdeki 5M sınırına kadar olan deneylerde tek makinede pandas daha hızlı. Spark'ın gerektiği yer, verinin tek makinenin belleğini
aştığı ölçek: projenin tam verisi (167M satır) bu ölçekte. Araştırma sorusundaki "büyük ölçekli tüketim verisi" ile pik talep analizi,
pandas ile değil Spark ile yapılabilir; Spark'ın burada ödediği bedel küçük veride birkaç saniyelik sabit maliyet.

## 7. Enerji kullanım dashboard'u

**Dosya:** `docs/dashboard/enerji_dashboard.html`: tarayıcıda çift tıklayarak açılır, internet gerektirmez
(grafik kütüphanesi dosyanın içinde). Yeniden üretmek için: `python -m src.ogrenci5_pik.s08c_dashboard`.

Pano, ekibin Spark ile ürettiği özet tablolardan (`metrics/`) beslenir; böylece 8M satırlık ham veriye dokunmadan
saniyeler içinde oluşturulur. Her grafiğin altında kaynağı (hangi öğrencinin hangi tablosu) yazılıdır.

| Bölüm | Ne gösteriyor? | Kaynak |
|---|---|---|
| Özet kartlar | Hane sayısı, ortalama günlük tüketim, en yüksek pik, en sık pik saati, pik günü sayısı, pik tahmini hatası | Öğrenci 3, 4, 5 |
| Günlük tüketim | Hane başı günlük tüketim ve 30 günlük ortalama; az aboneli ilk dönem gri | Öğrenci 3 |
| Günlük pik yükü | Her günün pik yükü, %90 eşiği ve 65 pik günü | Öğrenci 5 |
| Pik takvimi | Gün × hafta ısı haritası | Öğrenci 5 |
| Gün içi tüketim profili | ACORN gruplarına göre ortalama saatlik tüketim | Öğrenci 3 |
| Mevsim ve hane grubu | Mevsim × ACORN ortalama günlük tüketim | Öğrenci 3 |
| Pik talep tahmini | Test döneminde gerçek pik, model tahmini ve "dün aynı saat" tahmini | Öğrenci 4 |
| Pike kim katkı yapıyor? | Hane tiplerinin hane payı, gün boyu ve pik saatindeki payı | Öğrenci 5 |
| Yük süresi eğrisi | Saatlerin yüke göre sıralanışı | Öğrenci 5 |
| Performans: süre / bellek | Spark ve pandas, 100K / 1M / 5M, CSV / Parquet | Öğrenci 5 |

Etkileşim: grafiklerin üzerine gelince değerler görünür; zaman serilerinde alttaki kaydırıcıyla dönem seçilir;
açıklamadaki bir seriye tıklayınca seri gizlenir / gösterilir; üstteki menüyle bölümler arasında geçilir.

## 8. Sınırlamalar

- **Örneklem:** 242 hane, tamamı Std tarife (README). Dinamik tarifenin pike etkisi bu veriyle incelenemiyor.
- **Hane tipleri** Öğrenci 4'ün merkezlerine en yakın atamayla elde edildi; Öğrenci 4'ün etiketleriyle 240 haneden ~2'si farklı olabilir.
- **Pik günü eşiği** iki kışın birlikte değerlendirildiği %90'lık dilim; ılık 2013-14 kışı neredeyse hiç pik günü almıyor.
- **Performans ölçümleri** tek makinede (Colab, 2 çekirdek) yapıldı; Spark'ın asıl gücü olan birden çok makineye dağıtım test edilmedi.
  Süreler makineye bağlı, karşılaştırmalar aynı makinedeki ölçümler arasında anlamlı. 167M satır için bellek tahmini doğrusal ölçeklemeyle kaba bir tahmin.
- **Dış etkenler:** Veri setinde hava durumu gibi bilgiler yok; iki kış arasındaki fark bu yüzden yalnızca betimlendi, nedeni test edilmedi.
