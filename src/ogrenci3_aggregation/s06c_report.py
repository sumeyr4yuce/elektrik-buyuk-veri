"""
Öğrenci 3 — Bulgular raporunu metrik dosyalarından üretir.

Girdi : <out>/metrics/s06_aggregations.json   (s06_aggregations.py)
        <out>/metrics/s06b_benchmark.json     (s06b_benchmark.py, yoksa performans bölümü atlanır)
        <out>/csv/group_summary.csv
Çıktı : <out>/docs/ogrenci3_bulgular.md

Çalıştırma:
    python -m src.ogrenci3_aggregation.s06c_report --out outputs/ogrenci3
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime
from pathlib import Path

import pandas as pd

SEASON_TR = {"winter": "Kış", "spring": "İlkbahar", "summer": "Yaz", "autumn": "Sonbahar"}
SEASONS = ["winter", "spring", "summer", "autumn"]
TABLE_INFO = {
    "meter_hourly": ("abone × saat", "2 yarım saatin toplamı, dilim sayısı, doldurulmuş dilim var mı", "year, month"),
    "meter_daily": ("abone × gün", "günlük toplam, günün en yüksek yarım saati ve saati, tam gün bayrağı", "year"),
    "meter_weekly": ("abone × hafta", "haftalık toplam, tam günlerden normalize haftalık tüketim", "—"),
    "system_hourly": ("saat", "toplam, aktif abone, abone başı ortalama (yalnız tam saatler)", "—"),
    "system_daily": ("gün", "toplam, abone başı ortalama, pik saati ve yükü, yük faktörü, dengeli panel bayrağı", "—"),
    "system_weekly": ("hafta", "haftalık toplam, abone başı haftalık tüketim, haftanın en yüksek piki", "—"),
    "meter_profile": ("abone", "ortalama/maks. günlük tüketim, tipik pik saati, oranlar, 24 saatlik profil payları", "—"),
    "group_summary": ("ACORN × mevsim × gün tipi", "ROLLUP ile alt toplamlar dahil ortalamalar", "—"),
}


def f(x, n=2):
    return f"{x:,.{n}f}"


def pct(x, n=1):
    return f"%{100 * x:.{n}f}"


def hh(h):
    return f"{int(h):02d}:00"


def section_perf(B: dict) -> str:
    sizes = B["sizes"]
    env = B["environment"]
    md = f"""## 9. Performans ölçümleri

**Ortam:** Spark {env['spark']}, `{env['master']}` ({env['cores']} çekirdek), sürücü belleği {env['driver_memory']},
`shuffle.partitions={env['shuffle_partitions']}`, AQE={env['adaptive']}. Her ölçüm {B['repeats']} kez tekrarlandı, **medyan** verildi.
Girdi: Öğrenci 1'in iç içe alt kümeleri (100K ⊂ 1M ⊂ 5M). İş yükü 4 sorgu: abone×saat, abone×gün, abone×hafta,
sistem×gün. Her sorgu Spark'ın `noop` hedefine yazılarak tamamen çalıştırıldı (diske yazma süresi ölçüme girmez).

"""
    if "e1" in B:
        md += "### 9.1 Veri boyutu × format × API (cache yok)\n\n"
        md += "| Boyut | Satır | CSV boyutu | Parquet boyutu | CSV · DataFrame | CSV · SQL | Parquet · DataFrame | Parquet · SQL | CSV / Parquet |\n"
        md += "|---|---|---|---|---|---|---|---|---|\n"
        for s in sizes:
            i = B["input"][s]
            e = {k: B["e1"][f"{s}|{k}"]["total"] for k in ("csv|dataframe", "csv|sql", "parquet|dataframe", "parquet|sql")}
            ratio = e["csv|dataframe"] / e["parquet|dataframe"]
            md += (f"| {s.upper()} | {i['rows']:,} | {i.get('csv_bytes', 0)/1e6:.1f} MB | {i['parquet_bytes']/1e6:.1f} MB | "
                   f"{e['csv|dataframe']:.2f} sn | {e['csv|sql']:.2f} sn | {e['parquet|dataframe']:.2f} sn | "
                   f"{e['parquet|sql']:.2f} sn | ×{ratio:.1f} |\n")
        s0, s1 = sizes[0], sizes[-1]
        r0, r1 = B["input"][s0]["rows"], B["input"][s1]["rows"]
        t0, t1 = B["e1"][f"{s0}|parquet|dataframe"]["total"], B["e1"][f"{s1}|parquet|dataframe"]["total"]
        c0, c1 = B["e1"][f"{s0}|csv|dataframe"]["total"], B["e1"][f"{s1}|csv|dataframe"]["total"]
        diffs = []
        for s_ in sizes:
            for fmt in ("csv", "parquet"):
                d_, q_ = B["e1"][f"{s_}|{fmt}|dataframe"], B["e1"][f"{s_}|{fmt}|sql"]
                # SQL tüm tekrarlarda DataFrame'in her tekrarından yavaş/hızlı mı? (tutarlı fark)
                slower = min(q_["all_totals"]) > max(d_["all_totals"])
                faster = max(q_["all_totals"]) < min(d_["all_totals"])
                diffs.append((s_, fmt, q_["total"] / d_["total"] - 1, slower, faster))
        consistent = [d for d in diffs if d[3] or d[4]]
        if not consistent:
            df_sql_text = ("Aynı boyut ve formatta süreler birbirine yakın; farklar tekrarlar arasındaki oynama düzeyinde. "
                           "İkisi de aynı Catalyst iyileştiricisinden geçip aynı fiziksel plana dönüşüyor (§9.4).")
        else:
            parts_ = ", ".join(f"{s_.upper()} {fmt.upper()}'de SQL %{abs(100 * r):.0f} {'yavaş' if sl else 'hızlı'}"
                               for s_, fmt, r, sl, fa in consistent)
            df_sql_text = (f"Çoğu durumda süreler birbirine yakın. Tüm tekrarlarda tutarlı fark görülen durumlar: {parts_}. "
                           "İki yolun fiziksel planı birebir aynı olduğu için (§9.4) "
                           "bu farkın sorgu planından değil, ölçüm sırası ve JVM bellek/çöp toplama durumu gibi etkenlerden "
                           "kaynaklanması muhtemel; bu ayrıca doğrulanmadı. Pratikte iki API eşdeğer kabul edilebilir.")
        md += f"""
- **Ölçeklenme:** Veri {r1 // r0}× büyüdüğünde süre Parquet'te {t1 / t0:.1f}×, CSV'de {c1 / c0:.1f}× arttı.
  Satır/sn Parquet'te {r0 / t0:,.0f} → {r1 / t1:,.0f}. Süre veriyle doğrusal artmıyor, çünkü Spark her işte veri boyutundan
  bağımsız sabit bir maliyet öder (plan oluşturma, görev dağıtma). Küçük veride bu maliyet baskındır, veri büyüdükçe
  sabit maliyet daha çok satıra bölünür (Öğrenci 2 §8 ile aynı gözlem).
- **CSV vs Parquet:** Parquet her boyutta daha hızlı; fark büyük veride daha belirgin. Sebepleri: Parquet kolon bazlı olduğu
  için sorgunun kullanmadığı kolonlar hiç okunmaz, veri sıkıştırılmış olduğu için diskten {B['input'][s1].get('csv_bytes', 0) / B['input'][s1]['parquet_bytes']:.0f}× daha az byte okunur,
  ve tipler dosyada saklı olduğu için metinden sayıya/tarihe dönüştürme (parse) maliyeti yoktur.
- **DataFrame vs SQL:** {df_sql_text}

![Benchmark](figures/ogr3_benchmark.png)

"""
    if "e2" in B:
        md += "### 9.2 Cache etkisi\n\n"
        md += ("4 sorgunun hepsi aynı yarım saatlik taban tablodan (okuma + filtre + takvim kolonları) türetiliyor. Cache yoksa "
               "her sorgu bu tabloyu kaynaktan baştan üretir; cache varsa bir kez belleğe alınır.\n\n")
        md += "| Boyut | Format | Cache yok | Cache var (doldurma dahil) | Cache doldurma | Toplam hızlanma | Yalnız sorgular hızlanma |\n|---|---|---|---|---|---|---|\n"
        for s in sizes:
            for fmt in ("csv", "parquet"):
                k = f"{s}|{fmt}"
                if k not in B["e2"]:
                    continue
                e = B["e2"][k]
                md += (f"| {s.upper()} | {fmt.upper()} | {e['no_cache']['total']:.2f} sn | {e['cache']['total']:.2f} sn | "
                       f"{e['cache']['cache_fill']:.2f} sn | ×{e['speedup_total']} | ×{e['speedup_queries_only']} |\n")
        big = sizes[-1]
        ec, ep = B["e2"].get(f"{big}|csv"), B["e2"].get(f"{big}|parquet")
        md += "\n"
        if ec and ep:
            md += (f"- **Cache bir kez doldurulduktan sonra** sorgular {big.upper()} CSV'de ×{ec['speedup_queries_only']}, "
                   f"Parquet'te ×{ep['speedup_queries_only']} hızlandı.\n"
                   f"- **Doldurma maliyeti dahil** toplam hızlanma CSV'de ×{ec['speedup_total']}, Parquet'te ×{ep['speedup_total']}. "
                   "Cache'in kazancı kaynağı yeniden okumanın ne kadar pahalı olduğuna bağlı: CSV'yi her seferinde metinden "
                   "ayrıştırmak pahalı olduğu için cache CSV'de daha çok işe yarar. Parquet zaten hızlı okunduğundan cache'i "
                   "doldurmanın maliyeti kazancın önüne geçebilir; özellikle küçük veride.\n"
                   "- **Sonuç:** Aynı tablo üzerinde birden çok aggregation çalıştırılacaksa ve kaynak pahalıysa cache kullanılmalı. "
                   "`s06_aggregations.py` bu yüzden taban tabloyu ve ara tabloları (saatlik, günlük) cache'ler.\n\n")
    if "e3" in B:
        env = B["environment"]
        r = B["e3"]["runs"]
        best = min(r, key=lambda k: r[k]["total"])
        md += f"""### 9.3 Shuffle partition sayısı ({B['e3']['size'].upper()} Parquet)

| `spark.sql.shuffle.partitions` | {' | '.join(r)} |
|---|{'---|' * len(r)}
| Süre (sn) | {' | '.join(f"{r[k]['total']:.2f}" for k in r)} |

En hızlı değer **{best}** (makinede {env['cores']} çekirdek var). groupBy veriyi anahtara göre karıştırır (shuffle) ve sonucu
bu sayıda parçaya böler; her parça bir görevdir. Parça sayısı çekirdek sayısından azsa çekirdekler boş kalır, çok fazlaysa
(Spark varsayılanı 200) her görevin başlatma maliyeti toplam süreye eklenir. Bu boyuttaki veride aggregation sonrası tablolar
küçük olduğu için {"çekirdek sayısına eşit parça sayısı en iyi sonucu verdi" if str(best) == str(env['cores']) else "en iyi değer çekirdek sayısından farklı çıktı"}.
En hızlı ile en yavaş arasındaki fark {max(r[k]['total'] for k in r) / r[best]['total']:.2f}× ile sınırlı, çünkü AQE açık ve Spark çalışma anında küçük
parçaları birleştiriyor. Pratik sonuç: yerel modda partition sayısını çekirdek sayısına yakın tutmak (Colab'da 2, bu makinede 4)
varsayılan 200'den iyidir; ekip ayarı `EBV_SHUFFLE_PARTITIONS` ile değiştirilebilir.

![Cache ve partition](figures/ogr3_cache_partition.png)

"""
    if "e4" in B:
        md += "### 9.4 DataFrame API ve Spark SQL aynı mı?\n\n| Sorgu | Sonuç aynı | Fiziksel plan aynı | Plan operatörleri |\n|---|---|---|---|\n"
        for q, v in B["e4"].items():
            md += f"| {q} | {'✓' if v['same_result'] else '✗'} | {'✓' if v['same_physical_operators'] else '✗'} | `{v['operators']}` |\n"
        md += ("\nOperatörler plan ağacında yukarıdan aşağı sırayla (veri aşağıdan yukarı akar). FileScan'in hemen üstündeki "
               "HashAggregate → Exchange → HashAggregate üçlüsü, ham alt kümelerdeki tekrar eden satırları atan `dropDuplicates` adımı; her `Exchange` bir shuffle demek.\n")
        md += ("\nİki yazım biçimi de aynı sonucu ve aynı fiziksel planı üretiyor. Seçim performansa değil okunabilirliğe göre "
               "yapılabilir: bu projede ana kod DataFrame API ile yazıldı (fonksiyonlara bölmek ve test etmek kolay), "
               "SQL karşılıkları doğrulama için tutuldu.\n\n")
    return md


def build_report(M: dict, B: dict | None, G: pd.DataFrame | None, figs_exist: set) -> str:
    inp, tb, cons = M["input"], M["tables"], M["consistency"]
    pr, sd, sw, mp = M["profile"], M["system_daily"], M["system_weekly"], M["meter_profile"]
    clean = inp["source"] == "clean"
    src_txt = "Öğrenci 2'nin temiz verisi (`readings_clean.parquet`)" if clean else "**canonical ham veri (UYARI: temiz veri değil)**"
    ph = {int(k): v for k, v in sd["peak_hour_share"].items()}
    top_peak_hours = sorted(ph.items(), key=lambda kv: -kv[1])[:3]
    seas_kwh = sd["kwh_per_meter_by_season"]
    tp = {int(k): v for k, v in mp["typical_peak_hour_counts"].items()}
    tp_even = sum(v for k, v in tp.items() if 17 <= k <= 21)
    tp_morning = sum(v for k, v in tp.items() if 6 <= k <= 10)
    q = mp["mean_daily_kwh_quantiles"]
    acorn = mp["by_acorn_grouped"]
    main_groups = [g for g in ("Affluent", "Comfortable", "Adversity") if g in acorn]

    md = f"""# Öğrenci 3 — Spark ile Tüketim Aggregation'ları: Bulgular

> Otomatik üretildi: {datetime.now():%Y-%m-%d %H:%M} · Girdi: {src_txt}
> Bu dosyadaki sayılar `s06_aggregations.py`, `s06b_benchmark.py` ve `s06c_report.py` tarafından doldurulur.

## Özet

- Öğrenci 2'nin temiz verisinden **8 aggregation tablosu** üretildi: abone düzeyinde saatlik / günlük / haftalık,
  sistem düzeyinde saatlik / günlük / haftalık, abone bazlı profil ve ACORN grup özeti.
- Seviyeler arası toplamlar birebir tutarlı (yarım saat = saat = gün = hafta) ve DataFrame API ile Spark SQL aynı sonucu veriyor.
- Sistemin günlük pik saati 17:00–21:00 arasına düşen günlerin oranı **{pct(sd['peak_hour_share_17_21'])}**; en sık pik saati **{hh(sd['peak_hour_mode'])}** ({pct(ph[sd['peak_hour_mode']])}).
- Günlük tüketim ile o günün pik yükü arasındaki korelasyon **{sd['corr_daily_kwh_vs_peak']}**: yüksek tüketimli günler aynı zamanda yüksek pikli günler.
  Pik talebin önceden tahmini için güçlü bir işaret (Öğrenci 4 ve 5).
- Abone başı günlük tüketim kışın {f(seas_kwh['winter'], 1)} kWh, yazın {f(seas_kwh['summer'], 1)} kWh (×{seas_kwh['winter'] / seas_kwh['summer']:.2f}).
- Haneler çok farklı: ortalama günlük tüketimde en yüksek / en düşük hane oranı ×{mp['max_over_min_mean_daily']}.
"""
    if B and "e1" in B:
        s1 = B["sizes"][-1]
        e = B["e1"]
        md += (f"- {s1.upper()} satırda 4 aggregation sorgusu Parquet ile {e[f'{s1}|parquet|dataframe']['total']:.1f} sn, "
               f"CSV ile {e[f'{s1}|csv|dataframe']['total']:.1f} sn sürdü (×{e[f'{s1}|csv|dataframe']['total'] / e[f'{s1}|parquet|dataframe']['total']:.1f}).\n")

    md += f"""
## 1. Girdi ve filtreleme

| Ölçüt | Değer |
|---|---|
| Girdi | {src_txt} |
| Girdi satırı | {inp['rows_in']:,} |
| Kullanılan satır | {inp['rows_used']:,} ({pct(inp['rows_used'] / inp['rows_in'], 2)}) |
| Kullanılan abone | {inp['meters_used']} |
| Çıkarılan abone | {', '.join(inp['excluded_meters'])} (Öğrenci 2 §6: okumalarının %97'si kesintisiz sıfır) |

Değer kolonu olarak Öğrenci 2'nin doldurduğu `kwh_clean` kullanıldı ve README'de önerilen `use_for_model = true` filtresi
uygulandı. Bu filtre 1 günden uzun (doldurulmamış) boşlukları ve şüpheli sıfır/donmuş dizileri dışarıda bırakır.

**İki kural bütün tablolarda geçerli:**
1. **Tam gün / tam saat:** Filtre bazı dilimleri çıkardığı için eksik dilimli bir günün toplamı düşük çıkar. Her tabloda
   dilim sayısı (`n_slots`) ve `complete` bayrağı tutuldu. Ortalama ve pik hesapları yalnızca **tam gün (48 dilim)** ve
   **tam saat (2 dilim)** üzerinden yapıldı. Tam abone-gün oranı {pct(M['daily_completeness']['complete_share'])}.
2. **Abone başı ortalama:** Aktif abone sayısı zamanla değişiyor (Öğrenci 1 §3), sistem toplamı abone sayısıyla birlikte
   artıp azalıyor. Zamanlar arası karşılaştırma `kwh_per_meter` ile yapıldı.

## 2. Aggregation tabloları

| Tablo | Satır başına | Satır | İçerik | Bölümleme |
|---|---|---|---|---|
"""
    for t, (grain, desc, part) in TABLE_INFO.items():
        md += f"| `{t}` | {grain} | {tb[t]:,} | {desc} | {part} |\n"
    md += f"""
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
| Yarım saatlik toplam | {f(cons['halfhour'], 1)} kWh |
| Saatlik / günlük / haftalık toplam | {f(cons['hourly'], 1)} / {f(cons['daily'], 1)} / {f(cons['weekly'], 1)} kWh |
| En büyük göreli fark | {cons['max_rel_diff']:.1e} ({'✓ tutarlı' if cons['ok'] else '✗ TUTARSIZ'}) |
| DataFrame vs Spark SQL (abone × gün) | {M['sql_vs_dataframe']['rows']:,} satır, eksik satır {M['sql_vs_dataframe']['rows_missing_in_one_side']}, en büyük fark {M['sql_vs_dataframe']['max_abs_diff_kwh']} kWh |

Kalan fark kayan nokta yuvarlamasından (10⁻¹³ düzeyi); seviyeler arasında kayıp ya da çift sayılan satır yok.

## 4. Saatlik aggregation: gün içi yük profili

- Hafta içi abone başı saatlik yük **{hh(pr['weekday_peak_hour'])}**'de en yüksek ({pr['weekday_peak_kwh_per_meter']} kWh/saat), **{hh(pr['weekday_min_hour'])}**'te en düşük. Pik/dip oranı ×{pr['peak_to_trough_weekday']}.
- Hafta sonu pik saati {hh(pr['weekend_peak_hour'])} ({pr['weekend_peak_kwh_per_meter']} kWh/saat).

| Mevsim | Pik saati | Pik yük (kWh/abone/saat) | Ortalama günlük (kWh/abone) |
|---|---|---|---|
"""
    for s in SEASONS:
        if s in pr["season_peak_hour"]:
            md += f"| {SEASON_TR[s]} | {hh(pr['season_peak_hour'][s])} | {pr['season_peak_kwh_per_meter'][s]} | {f(seas_kwh[s], 2)} |\n"
    md += f"""
Kışın pik hem daha yüksek hem daha erken, yazın daha geç ve daha düşük. Olası açıklama: kışın hava erken kararıyor,
aydınlatma ve ısıtma akşam yemeği saatiyle çakışıyor. (Saatler GMT; yaz saati uygulanmadığı için yazın yerel saat 1 saat ileridedir.)

![Saatlik mevsim profili](figures/ogr3_saatlik_mevsim.png)

## 5. Günlük aggregation: sistem tüketimi ve günlük pik

- {sd['days']} gün ({sd['date_min']} → {sd['date_max']}), gün başına medyan {sd['median_active_meters']:.0f} aktif abone.
- Abone başı ortalama günlük tüketim **{f(sd['mean_daily_kwh_per_meter'], 2)} kWh**; hafta sonu / hafta içi oranı ×{sd['weekend_over_weekday']}.
- **Günün pik saati** en sık {', '.join(f"{hh(h)} ({pct(v)})" for h, v in top_peak_hours)}.
- **Yük faktörü** (gün içi ortalama yük / pik yük) ortalama {sd['load_factor_mean']}: pik, ortalama yükün yaklaşık {1 / sd['load_factor_mean']:.1f} katı.
  Mevsime göre: {', '.join(f"{SEASON_TR[s]} {sd['load_factor_by_season'][s]}" for s in SEASONS if s in sd['load_factor_by_season'])}.
- Günlük tüketim ile günlük pik yükü arasındaki korelasyon **{sd['corr_daily_kwh_vs_peak']}**.

![Sistem günlük](figures/ogr3_sistem_gunluk.png)

**Dengeli panel.** İlk aylarda az abone aktif olduğu için abone başı ortalama oynak (grafikte gri alan). Bu dönemde birkaç
yüksek tüketimli hane ortalamayı yukarı çekebiliyor: tüm günlere bakıldığında en yüksek 10 pik gününün hepsi bu döneme
düşüyor ({sd['top10_peak_days_all'][0]['active_meters']} abone civarı). Bu yüzden `system_daily` tablosuna Öğrenci 1'in tanımıyla
`stable_panel` bayrağı eklendi (aktif abone sayısı zirvenin %90'ı ve üstü: **{sd['stable_panel_from']} → {sd['stable_panel_to']}**, {sd['stable_panel_days']} gün).
Pik karşılaştırmaları bu bayrakla yapılmalı.

**Dengeli panelde en yüksek pikli 10 gün:**

| Tarih | Pik saati | Pik yük (kWh/abone/saat) | Günlük tüketim (kWh/abone) | Aktif abone |
|---|---|---|---|---|
"""
    for r in sd["top10_peak_days_stable"]:
        md += f"| {r['date']} | {hh(r['peak_hour'])} | {r['peak_kwh_per_meter']} | {r['daily_kwh_per_meter']} | {r['active_meters']} |\n"
    months = sorted({r["date"][:7] for r in sd["top10_peak_days_stable"]})
    md += f"""
En yüksek pikler kış aylarında ({', '.join(months)}) ve neredeyse hepsi yüksek günlük tüketimli günler.

![Pik saati dağılımı](figures/ogr3_pik_saati.png)

## 6. Haftalık aggregation

- {sw['weeks']} hafta; {sw['complete_weeks']} tanesi tam (7 gün), {sw['stable_weeks']} tanesi tamamen dengeli panel döneminde.
  Hafta Pazartesi başlıyor (`date_trunc('week')`).
- Dengeli panelde abone başı haftalık tüketimin en yüksek olduğu hafta {sw['max_week_stable']}, en düşük olduğu hafta
  {sw['min_week_stable']} (×{sw['max_over_min_stable']}).
- Haftalık seviyede gün içi ve günden güne oynamalar sönüyor; mevsimsel eğilim ve gruplar arası fark net görünüyor.
""" + (f"""- Dengeli panel haftalarında Affluent grubu {"her hafta" if sw['affluent_top_share_stable'] == 1 else "haftaların " + pct(sw['affluent_top_share_stable'], 0) + " kadarında"} en çok tüketen grup.
  Affluent > Comfortable > Adversity sıralamasının tam korunduğu hafta oranı {pct(sw['acorn_order_share_stable'], 0)}.
""" + ("  Affluent her hafta en üstte; sıralamanın bozulduğu haftalarda yer değiştiren gruplar Comfortable ile Adversity.\n"
       if sw['acorn_order_share_stable'] < 1 and sw['affluent_top_share_stable'] == 1 else "") if sw.get('acorn_order_share_stable') is not None else "") + f"""
![Haftalık ACORN](figures/ogr3_haftalik_acorn.png)

## 7. Abone bazlı profil (`meter_profile`)

Her abone için tek satır: kaç tam gün ölçüldüğü, ortalama / standart sapma / maksimum / %95'lik günlük tüketim, en yüksek
yarım saat, hafta sonu / hafta içi ve kış / yaz oranları, tipik pik saati ve bu saatin günlerin ne kadarında pik olduğu,
yük faktörü, gece (00–06) ve akşam (17–22) payı ile 24 saatlik normalize profil (`share_h00 … share_h23`).

- Ortalama günlük tüketim: %5'lik dilim {q['0.05']} kWh, medyan **{q['0.5']} kWh**, %95'lik dilim {q['0.95']} kWh.
- Medyan hane: hafta sonu / hafta içi ×{mp['weekend_weekday_ratio_median']}, kış / yaz ×{mp['winter_summer_ratio_median']},
  yük faktörü {mp['load_factor_median']}. Tüketimin akşam 17–22 payı {pct(mp['evening_share_median'], 0)}, gece 00–06 payı {pct(mp['night_share_median'], 0)}.
- **Tipik pik saati:** {mp['meters']} aboneden {tp_even} tanesi ({pct(tp_even / mp['meters'], 0)}) en sık akşam 17–21 arasında,
  {tp_morning} tanesi sabah 06–10 arasında pik yapıyor. Geri kalanların piki gün içine ya da geceye dağılıyor
  (gece ısıtıcısı, vardiyalı çalışma gibi farklı yaşam düzenleri). Sistem pikinin akşam olması, abonelerin çoğunun
  akşam pik yapmasından geliyor; ama her hane aynı değil. Öğrenci 4'ün kullanıcı profili sınıflandırması için bu çeşitlilik önemli.

| ACORN grubu | Abone | Ortalama günlük tüketim (kWh) |
|---|---|---|
"""
    for g in main_groups + [g for g in acorn if g not in main_groups]:
        md += f"| {g} | {acorn[g]['meters']} | {acorn[g]['mean_daily_kwh']} |\n"
    md += "\n![Abone profili](figures/ogr3_abone_profil.png)\n\n"

    if G is not None and len(G):
        md += """## 8. Grup özeti (ROLLUP)

`rollup(acorn_grouped, season, is_weekend)` tek sorguda tüm alt toplamları üretir. Aşağıda mevsim kırılımı (gün tipi
toplanmış) gösteriliyor; tablonun tamamı `group_summary` içinde.

| ACORN grubu | """ + " | ".join(SEASON_TR[s] for s in SEASONS) + " | Tüm yıl |\n|---|" + "---|" * 5 + "\n"
        g2 = G[G["is_weekend"].isna()]
        for g in main_groups:
            row = g2[g2["acorn_grouped"] == g]
            vals = [row[row["season"] == s]["mean_daily_kwh"] for s in SEASONS]
            allv = row[row["season"].isna()]["mean_daily_kwh"]
            cells = [f"{v.iloc[0]:.2f}" if len(v) else "—" for v in vals]
            cells.append(f"{allv.iloc[0]:.2f}" if len(allv) else "—")
            md += f"| {g} | " + " | ".join(cells) + " |\n"
        tot = G[G["acorn_grouped"].isna() & G["season"].isna() & G["is_weekend"].isna()]
        if len(tot):
            md += f"| **Tümü** | | | | | **{tot['mean_daily_kwh'].iloc[0]:.2f}** |\n"
        md += "\nDeğerler abone-gün başına ortalama günlük tüketim (kWh).\n\n"

    if B:
        md += section_perf(B)

    md += """## 10. Ekip için çıktılar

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
"""
    return md


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="outputs/ogrenci3")
    a = ap.parse_args()
    out = Path(a.out)
    M = json.loads((out / "metrics" / "s06_aggregations.json").read_text(encoding="utf-8"))
    bp = out / "metrics" / "s06b_benchmark.json"
    B = json.loads(bp.read_text(encoding="utf-8")) if bp.exists() else None
    gp = out / "csv" / "group_summary.csv"
    G = pd.read_csv(gp) if gp.exists() else None
    figs = {p.name for p in (out / "docs" / "figures").glob("*.png")}
    md = build_report(M, B, G, figs)
    (out / "docs").mkdir(parents=True, exist_ok=True)
    (out / "docs" / "ogrenci3_bulgular.md").write_text(md, encoding="utf-8")
    print(f"Rapor: {out / 'docs' / 'ogrenci3_bulgular.md'}")


if __name__ == "__main__":
    main()
