# Öğrenci 4 — Pik Talep Tahmini ve Hane Profilleri: Bulgular

> Otomatik üretildi: 2026-11-28 23:01 · Girdi: Öğrenci 3'ün aggregation tabloları (`meter_hourly`, `meter_profile`)
> Bu dosyadaki sayılar `s07a_kumeleme.py`, `s07b_tahmin.py` ve `s07c_rapor.py` tarafından doldurulur.

## Özet: araştırma sorusunun cevabı

**Evet, pik talep bir gün önceden tahmin edilebiliyor.** Test döneminin 180 gününde sistemin ertesi günkü pik yükü
ortalama **%4.4** hatayla tahmin edildi; pik saati günlerin **%98**'inde
gerçek saatin ±1 saat içinde, %63'ünde tam isabetli.

Ama tahmin edilebilirliğin çoğu serinin kendisinden geliyor: "yarın = dün aynı saat" diyen basit tahmin bile pik yükünü
%4.7 hatayla buluyor. Model (Spark MLlib GBT) bunun üstüne:
- hane × saat düzeyinde hatayı **%11.4**, akşam pikinde (17–21 GMT) **%12.1** azaltıyor,
- sistem pik saatinin tam isabet oranını yükseltiyor: %53 → **%63**,
- sistem pik yükü hatasını düşürüyor: %4.7 → %4.4 (küçük ama tutarlı).

Ayrıca hane profilleri kümelendi: haneler **3 tüketim tipine** ayrılıyor; en farklı grup gece ısıtması yapan
8 hane.

## 1. Kurgu: gün öncesi tahmin

| Adım | Seçim | Neden |
|---|---|---|
| Satır | hane × saat (`meter_hourly`, yalnız tam saatler) | 2012-05-25 sonrası 2,577,015 eğitim satırı: model büyük veriyle eğitilir. Sistem düzeyindeki ~640 günlük seri tek başına çok küçük olurdu. |
| Hedef | o saatin tüketimi (kWh) | Hane tahminleri saat saat toplanınca sistemin yük eğrisi, onun en yüksek noktası da tahmin edilen pik olur. |
| Öznitelikler | dün aynı saat, geçen hafta aynı saat, son 7 gün aynı saat ortalaması, saat, haftanın günü, ay | Hepsi tahmin anında (dünün sonunda) bilinen bilgiler. Öğrenci 1: 1 günlük otokorelasyon r = 0.95, 1 haftalık r = 0.93. |
| Gecikmeler | zaman damgası kaydırılarak **join** | Bir hanede eksik saat varsa "önceki satır" dün olmayabilir (Öğrenci 1 §2 uyarısı). |
| 7 günlük ortalama | Spark **window**, `rangeBetween(-7 gün, -1 gün)` | Satır sayısına değil zaman aralığına göre; bugünü içermez. |
| Bölme | **zamana göre**: eğitim 2012-05-25 → 2013-09-01 öncesi, test 2013-09-01 → 2014-02-27 | Rastgele bölmede model yarını tahmin ederken ertesi günü eğitimde görmüş olurdu. Test bir kışı (en yüksek pikler) içeriyor. |
| Model | `GBTRegressor` (40 ağaç, derinlik 6) | Doğrusal olmayan ilişkileri (saat × mevsim) yakalar, ölçekleme gerektirmez, Spark MLlib'de dağıtık eğitilir. |
| Kıyas | "yarın = dün aynı saat" | Tek başına bir hata sayısı iyi mi kötü mü söylemez; model ancak bu basit kuralı geçiyorsa değerlidir. |

## 2. Hane × saat düzeyi sonuçlar (test dönemi)

| | Model (GBT) MAE | Dün aynı saat MAE | İyileşme |
|---|---|---|---|
| Tüm saatler | 0.1996 kWh | 0.2252 kWh | %11.4 |
| Akşam piki (17–21 GMT) | 0.2721 kWh | 0.3096 kWh | %12.1 |

Ortalama saatlik tüketim 0.459 kWh olduğundan tek bir hanenin tek bir saati hâlâ zor tahmin ediliyor
(çamaşır makinesi, fırın, su ısıtıcı gibi anlık yükler). Bu gürültü, haneler toplanınca büyük ölçüde birbirini götürüyor;
bu yüzden sistem düzeyindeki hata (§3) çok daha düşük.

**Model en çok neye dayanıyor?**

| Öznitelik | Önem |
|---|---|
| Son 7 gün aynı saat ort. | %73.1 |
| Saat | %8.8 |
| Dün aynı saat | %7.2 |
| Geçen hafta aynı saat | %5.9 |
| Ay | %3.1 |
| Haftanın günü | %2.0 |

Son 7 günün aynı saat ortalaması tek başına önemin %73'ini taşıyor. Tek bir günün değeri ("dün aynı saat")
o günün tesadüflerini de içerir; 7 günün ortalaması bu gürültüyü süzüp hanenin o saatteki *alışkanlığını* verir.
Model temelde "hanenin bu saatteki alışkanlığı + saatin ve mevsimin düzeltmesi" öğreniyor.

![Öznitelik önemi](figures/ogr4_oznitelik_onem.png)

## 3. Sistem düzeyi: günlük pik (180 test günü)

Hane tahminleri her saat için ortalanarak sistemin abone başı yük eğrisi elde edildi; her gün için en yüksek saat
"pik yükü", o saat "pik saati" olarak alındı (yalnız 24 saati tam günler).

| | Model (GBT) | Dün aynı saat |
|---|---|---|
| Pik yükü hatası (ortalama, %) | **%4.42** | %4.74 |
| Pik yükü hatası (kWh / abone / saat) | 0.0318 | 0.0342 |
| Pik saati tam isabet | **%63.3** | %52.8 |
| Pik saati ±1 saat içinde | **%97.8** | %96.1 |

![Günlük pik](figures/ogr4_gunluk_pik.png)
![Örnek hafta](figures/ogr4_ornek_hafta.png)

**Neden sistem düzeyinde fark küçük?** ~230 hanenin ortalaması alındığında rastgele dalgalanmalar birbirini götürür;
geriye çok düzenli bir günlük döngü kalır (Öğrenci 3: pik saati günlerin %98.4'ünde 17:00–21:00 arası). Böyle bir seride
"dünü tekrarla" zaten güçlü bir tahmindir. Modelin katkısı en çok döngünün *bozulduğu* günlerde görünür: hafta sonu–hafta
içi geçişleri ve soğuk hava dalgaları (örnek haftada 12 Ocak Pazar akşamı piki).

## 4. Deney: eğitim verisi boyutu

| Eğitim satırı | Eğitim süresi (sn) | Satır / sn | Test MAE (kWh) |
|---|---|---|---|
| 100,045 | 38.2 | 2,619 | 0.2025 |
| 1,001,864 | 66.1 | 15,157 | 0.1993 |
| 2,577,015 | 196.6 | 13,108 | 0.1996 |

- **Doğruluk:** 100K → 1M satırda hata azalıyor (0.2025 → 0.1993); 1M'den sonra artış yok
  (0.1996). 6 öznitelikli bir model için 1M satır, öğrenilecek örüntüyü görmeye yetiyor. Daha fazla veri ancak
  daha zengin özniteliklerle (sıcaklık, tatil günleri) fayda sağlar.
- **Süre:** 100K → 1M'de veri 10 kat büyürken süre yalnızca 1.7 kat arttı;
  1M → 2.6M'de veri 2.6 kat, süre 3.0 kat arttı. GBT 40 ağacı sırayla kurar
  ve her ağaç Spark'ta ayrı işler başlatır: küçük veride bu sabit maliyet (görev planlama, iş başlatma) baskın, büyük veride
  gerçek hesaplama baskın ve süre veriyle neredeyse doğrusal artıyor. Öğrenci 2 ve 3'ün gözlemiyle aynı.
- **Ölçüm düzeni:** Her örnek eğitimden önce belleğe alındı; ölçümden önce bir ısınma eğitimi yapıldı
  (16.6 sn, ölçüme dahil değil). İlk denemede bu yapılmadığında 100K eğitimi 100 sn sürmüş, 1M'den yavaş
  çıkmıştı; aynı 100K eğitimi üst üste 3 kez çalıştırınca 40 → 27 → 28 sn oldu. İlk eğitim JVM'in kodu derlemesini (JIT)
  ve Spark'ın ilk iş kurulumunu da öder; adil kıyas için bu maliyet ölçümden çıkarılmalı.

![Eğitim boyutu](figures/ogr4_egitim_boyutu.png)

## 5. Hane profilleri (KMeans)

Her hanenin eğitim dönemindeki 24 saatlik ortalama tüketimi, **yerel saate** (Londra, yaz saati dahil) göre hesaplanıp kendi
toplamına bölündü: seviye farkı gider, yalnızca *şekil* kalır. Spark `pivot` ile hane başına 24 kolonlu vektör → MLlib KMeans.

- **İlk tur (k = 2…6):** silhouette en yüksek k = 2 (0.8556): 8 hane geri kalan
  herkesten çok net ayrılıyor. Diğer k'lerde silhouette 0.21–0.25 civarında.
- **İkinci tur:** bu küçük grup ayrılıp kalan 232 hane yeniden kümelendi; en iyi k = 2
  (silhouette 0.234).

| Küme | Hane | Ort. günlük tüketim (kWh) | Gece 00–06 payı | Gündüz 10–17 payı | Akşam 17–22 payı |
|---|---|---|---|---|---|
| Geç akşam pikli (20:00) | 127 | 10.7 | %16 | %29 | %30 |
| Erken akşam pikli, gündüz yüksek (18:00) | 105 | 9.7 | %13 | %34 | %30 |
| Gece ağırlıklı (01:00) | 8 | 15.0 | %53 | %18 | %12 |

![Küme profilleri](figures/ogr4_kume_profilleri.png)

**Yorum**
- **Gece ağırlıklı haneler** tüketimlerinin yarısını gece yapıyor ve ortalamadan fazla tüketiyor. Bu, İngiltere'de yaygın
  gece tarifeli elektrikli ısıtmanın (Economy 7, depolamalı ısıtıcı) tipik izi. Sistem pikine katkıları düşük; şebeke açısından
  "iyi" müşteriler.
- Geri kalan hanelerin arasındaki fark zayıf (silhouette 0.234): haneler kesin gruplar değil, bir süreklilik
  oluşturuyor. İki uç: gündüz de evde olan, piki erken (18:00) gelen haneler ve gündüz az, akşam geç (20:00–21:00) tüketen haneler.
- **ACORN ile ilişki:** her ACORN grubunun kümelere dağılımı (%):

| Küme | Affluent | Comfortable | Adversity |
|---|---|---|---|
| Geç akşam pikli (20:00) | 59 | 54 | 42 |
| Erken akşam pikli, gündüz yüksek (18:00) | 38 | 44 | 53 |
| Gece ağırlıklı (01:00) | 4 | 2 | 5 |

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
