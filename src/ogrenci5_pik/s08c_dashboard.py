"""
Öğrenci 5 (3/3) — Enerji kullanım dashboard'u.

Ekibin ürettiği özet tablolardan (metrics/) tek dosyalık, etkileşimli bir HTML pano üretir.
Spark gerekmez: girdiler Spark ile üretilmiş küçük özet tablolar. Pano internet olmadan açılır
(grafik kütüphanesi dosyanın içine gömülür); tarayıcıda çift tıklamak yeterli.

Bölümler ve kaynakları
  Özet kartlar            Öğrenci 3 (s06_system_daily, s06_meter_profile), Öğrenci 4 (s07b_tahmin), Öğrenci 5 (s08a_pik)
  1. Günlük tüketim       Öğrenci 3  s06_system_daily.csv
  2. Günlük pik yükü      Öğrenci 5  s08a_gunluk_pik.csv
  3. Pik takvimi          Öğrenci 5  s08a_gunluk_pik.csv
  4. Gün içi profil       Öğrenci 3  s06_meter_profile.csv
  5. Mevsim × ACORN       Öğrenci 3  s06_group_summary.csv
  6. Pik tahmini          Öğrenci 4  s07b_gunluk_pik.csv
  7. Pike kim katkı yapar Öğrenci 5  s08a_grup_katki.csv
  8. Yük süresi eğrisi    Öğrenci 5  s08a_yuk_suresi.csv
  9. Performans           Öğrenci 5  s08b_performans.csv

Çıktı: docs/dashboard/enerji_dashboard.html

Çalıştırma:
    python -m src.ogrenci5_pik.s08c_dashboard
"""
from __future__ import annotations

import html
import json
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.graph_objects as go

from src.common.config import DOCS_DIR, METRICS_DIR

OUT = DOCS_DIR / "dashboard" / "enerji_dashboard.html"

# Ekip grafik stiliyle aynı renkler (src/ogrenci1_veri_hazirlama/plot_style.py)
BLUE, ORANGE, AQUA, YELLOW = "#257de0", "#f47230", "#00b894", "#f2a600"
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
SEQ = [[0, "#f2f7fe"], [0.25, "#9dc8f7"], [0.5, "#338ced"], [0.75, "#1757ac"], [1, "#0e3d7e"]]
SEASON_TR = {"winter": "Kış", "spring": "İlkbahar", "summer": "Yaz", "autumn": "Sonbahar"}
SEASON_ORDER = ["Kış", "İlkbahar", "Yaz", "Sonbahar"]
MONTH_TR = ["Ocak", "Şubat", "Mart", "Nisan", "Mayıs", "Haziran", "Temmuz", "Ağustos", "Eylül", "Ekim",
            "Kasım", "Aralık"]
DOW_TR = ["Pzt", "Sal", "Çar", "Per", "Cum", "Cmt", "Paz"]


def tr_date(d) -> str:
    d = pd.Timestamp(d)
    return f"{d.day} {MONTH_TR[d.month - 1]} {d.year}"


def num(x, n=2) -> str:
    """Türkçe sayı biçimi: 1.234,56"""
    s = f"{x:,.{n}f}"
    return s.replace(",", "X").replace(".", ",").replace("X", ".")


def tr_months(fig, dates, every=3):
    """Tarih ekseninde Türkçe ay adları (Plotly'nin varsayılanı İngilizce)."""
    dates = pd.to_datetime(pd.Series(dates))
    ticks = pd.date_range(dates.min().to_period("M").to_timestamp(), dates.max(), freq=f"{every}MS")
    fig.update_xaxes(tickvals=ticks, ticktext=[f"{MONTH_TR[t.month - 1][:3]} {t.year}" for t in ticks],
                     hoverformat="%d.%m.%Y")
    return fig


def style(fig: go.Figure, height=360, ytitle="", xtitle="", legend=True) -> go.Figure:
    fig.update_layout(
        height=height, margin=dict(l=60, r=20, t=10, b=50), paper_bgcolor="white", plot_bgcolor="white",
        font=dict(family="Inter, Segoe UI, Arial, sans-serif", size=13, color=INK2),
        separators=",.", hovermode="x unified" if legend else "closest",
        hoverlabel=dict(bgcolor="white", bordercolor=GRID, font=dict(color=INK)),
        showlegend=legend, legend=dict(orientation="h", y=1.02, yanchor="bottom", x=0, font=dict(color=INK2)))
    fig.update_xaxes(title=xtitle, showgrid=False, linecolor=INK2, ticks="outside", tickcolor=GRID)
    fig.update_yaxes(title=ytitle, gridcolor=GRID, zeroline=False, linecolor=INK2)
    return fig


# ---------------------------------------------------------------------------
# Veri
# ---------------------------------------------------------------------------
def load() -> dict:
    m = METRICS_DIR
    D = {
        "sd": pd.read_csv(m / "s06_system_daily.csv", parse_dates=["date"]),
        "sw": pd.read_csv(m / "s06_system_weekly.csv", parse_dates=["week"]),
        "prof": pd.read_csv(m / "s06_meter_profile.csv"),
        "grp": pd.read_csv(m / "s06_group_summary.csv"),
        "tahmin_gun": pd.read_csv(m / "s07b_gunluk_pik.csv", parse_dates=["date"]),
        "tahmin": json.loads((m / "s07b_tahmin.json").read_text(encoding="utf-8")),
        "pik": pd.read_csv(m / "s08a_gunluk_pik.csv", parse_dates=["date"]),
        "pikM": json.loads((m / "s08a_pik.json").read_text(encoding="utf-8")),
        "katki": pd.read_csv(m / "s08a_grup_katki.csv"),
        "ld": pd.read_csv(m / "s08a_yuk_suresi.csv"),
    }
    perf = m / "s08b_performans.csv"
    D["perf"] = pd.read_csv(perf) if perf.exists() else None
    return D


# ---------------------------------------------------------------------------
# Grafikler
# ---------------------------------------------------------------------------
def fig_daily(D):
    sd = D["sd"].sort_values("date")
    st = sd[sd.stable_panel]
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=sd.date, y=sd.kwh_per_meter, mode="lines", line=dict(color=BLUE, width=1.5),
                             name="Günlük tüketim",
                             hovertemplate="%{y:.2f} kWh / hane<extra></extra>"))
    roll = st.set_index("date").kwh_per_meter.rolling("30D").mean()
    fig.add_trace(go.Scatter(x=roll.index, y=roll.values, mode="lines", line=dict(color=INK, width=2),
                             name="30 günlük ortalama", hovertemplate="%{y:.2f} kWh / hane<extra></extra>"))
    first = st.date.min()
    fig.add_vrect(x0=sd.date.min(), x1=first, fillcolor="#f2f2f2", line_width=0, layer="below")
    fig.add_annotation(x=sd.date.min(), y=1, yref="paper", xanchor="left", yanchor="top", showarrow=False,
                       text="az abone: oynak dönem", font=dict(size=11, color=INK2))
    style(fig, ytitle="kWh / hane / gün")
    fig.update_xaxes(rangeslider=dict(visible=True, thickness=0.06), type="date")
    tr_months(fig, sd.date, 3)
    return fig


def fig_peak(D):
    p = D["pik"].sort_values("date")
    thr = D["pikM"]["days"]["peak_day_threshold_kwh_per_meter"]
    pk = p[p.is_peak_day]
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=p.date, y=p.peak_kwh_per_meter, mode="lines", line=dict(color=BLUE, width=1.5),
                             name="Günlük pik yükü", customdata=np.stack([p.peak_hour], axis=-1),
                             hovertemplate="%{y:.3f} kWh / hane / saat · pik saati %{customdata[0]}:00<extra></extra>"))
    fig.add_trace(go.Scatter(x=pk.date, y=pk.peak_kwh_per_meter, mode="markers",
                             marker=dict(color=ORANGE, size=8, line=dict(color="white", width=2)),
                             name=f"Pik günü (en yüksek %10, {len(pk)} gün)",
                             hovertemplate="pik günü<extra></extra>"))
    fig.add_hline(y=thr, line=dict(color=INK2, width=1, dash="dash"))
    fig.add_annotation(x=1, xref="paper", y=thr, xanchor="right", yanchor="bottom", showarrow=False,
                       text=f"eşik {num(thr, 3)}", font=dict(size=11, color=INK2))
    style(fig, ytitle="kWh / hane / saat")
    fig.update_xaxes(rangeslider=dict(visible=True, thickness=0.06), type="date")
    tr_months(fig, p.date, 3)
    return fig


def fig_calendar(D):
    p = D["pik"].copy()
    p["week"] = p.date - pd.to_timedelta(p.date.dt.day_of_week, unit="D")
    p["dw"] = p.date.dt.day_of_week
    z = p.pivot_table(index="dw", columns="week", values="peak_kwh_per_meter")
    txt = p.assign(t=p.date.map(tr_date)).pivot_table(index="dw", columns="week", values="t", aggfunc="first")
    fig = go.Figure(go.Heatmap(
        z=z.values, x=z.columns, y=[DOW_TR[i] for i in z.index], text=txt.values, colorscale=SEQ, xgap=2, ygap=2,
        colorbar=dict(title=dict(text="kWh / hane / saat", side="right"), thickness=12),
        hovertemplate="%{text}<br>pik yükü %{z:.3f} kWh / hane / saat<extra></extra>"))
    style(fig, height=280, legend=False)
    fig.update_yaxes(autorange="reversed", showgrid=False)
    tr_months(fig, p.date, 3)
    return fig


def fig_profile(D):
    pr = D["prof"]
    pr = pr[pr.acorn_grouped.isin(["Affluent", "Comfortable", "Adversity"])]
    cols = [f"share_h{h:02d}" for h in range(24)]
    fig = go.Figure()
    for g, c in (("Affluent", BLUE), ("Comfortable", ORANGE), ("Adversity", AQUA)):
        s = pr[pr.acorn_grouped == g]
        y = (s[cols].multiply(s.mean_daily_kwh, axis=0)).mean().values
        fig.add_trace(go.Scatter(x=list(range(24)), y=y, mode="lines", line=dict(color=c, width=2),
                                 name=f"{g} ({len(s)} hane)", hovertemplate="%{y:.3f} kWh<extra>" + g + "</extra>"))
    style(fig, ytitle="Ortalama kWh / hane / saat", xtitle="Saat (GMT)")
    fig.update_xaxes(tickmode="array", tickvals=list(range(0, 24, 3)), ticktext=[f"{h:02d}:00" for h in range(0, 24, 3)])
    return fig


def fig_season_acorn(D):
    g = D["grp"]
    g = g[g.season.notna() & g.is_weekend.isna() & g.acorn_grouped.isin(["Affluent", "Comfortable", "Adversity"])].copy()
    g["Mevsim"] = g.season.map(SEASON_TR)
    fig = go.Figure()
    for grp, c in (("Affluent", BLUE), ("Comfortable", ORANGE), ("Adversity", AQUA)):
        s = g[g.acorn_grouped == grp].set_index("Mevsim").reindex(SEASON_ORDER)
        fig.add_trace(go.Bar(x=SEASON_ORDER, y=s.mean_daily_kwh, name=grp, marker=dict(color=c),
                             hovertemplate="%{y:.1f} kWh / hane / gün<extra>" + grp + "</extra>"))
    style(fig, ytitle="kWh / hane / gün")
    fig.update_layout(barmode="group", bargap=0.3, bargroupgap=0.08)
    return fig


def fig_forecast(D):
    t = D["tahmin_gun"].sort_values("date")
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=t.date, y=t.gercek, mode="lines", line=dict(color=INK, width=2), name="Gerçek pik",
                             hovertemplate="%{y:.3f}<extra>gerçek</extra>"))
    fig.add_trace(go.Scatter(x=t.date, y=t.model, mode="lines", line=dict(color=BLUE, width=2),
                             name="Model tahmini (Spark GBT)", hovertemplate="%{y:.3f}<extra>model</extra>"))
    fig.add_trace(go.Scatter(x=t.date, y=t.dun, mode="lines", line=dict(color=ORANGE, width=1.5, dash="dot"),
                             name="Basit tahmin: dün aynı saat", hovertemplate="%{y:.3f}<extra>dün</extra>"))
    style(fig, ytitle="Günlük pik yükü (kWh / hane / saat)")
    tr_months(fig, t.date, 1)
    return fig


def fig_contribution(D):
    k = D["katki"]
    k = k[(k.days == "pik_gunleri") & (k.dimension == "cluster_name")].sort_values("meter_share")
    fig = go.Figure()
    fig.add_trace(go.Bar(y=k.group, x=k.meter_share * 100, orientation="h", name="Hane payı",
                         marker=dict(color="#c9ced6"), hovertemplate="%{x:.1f}%<extra>hane payı</extra>"))
    fig.add_trace(go.Bar(y=k.group, x=k.daily_energy_share * 100, orientation="h", name="Gün boyu tüketim payı",
                         marker=dict(color=AQUA), hovertemplate="%{x:.1f}%<extra>gün boyu</extra>"))
    fig.add_trace(go.Bar(y=k.group, x=k.peak_energy_share * 100, orientation="h", name="Pik saatindeki yük payı",
                         marker=dict(color=BLUE), hovertemplate="%{x:.1f}%<extra>pik saatinde</extra>"))
    style(fig, height=330, xtitle="%")
    fig.update_layout(barmode="group", bargap=0.25, bargroupgap=0.08, hovermode="y unified", legend_traceorder="reversed")
    fig.update_yaxes(showgrid=False)
    fig.update_xaxes(showgrid=True, gridcolor=GRID)
    return fig


def fig_load_duration(D):
    ld, L = D["ld"], D["pikM"]["load_duration"]
    fig = go.Figure(go.Scatter(x=ld.pct_of_hours, y=ld.kwh_per_meter, mode="lines", line=dict(color=BLUE, width=2),
                               name="Yük süresi", hovertemplate="saatlerin %{x:.1f}%'i bu yükün üstünde: %{y:.3f}<extra></extra>"))
    mx = L["max_kwh_per_meter"]
    fig.add_hline(y=0.9 * mx, line=dict(color=ORANGE, width=1, dash="dash"))
    fig.add_annotation(x=100, y=0.9 * mx, xanchor="right", yanchor="bottom", showarrow=False,
                       text=f"maksimumun %90'ı: yalnızca {L['hours_above']['90pct_of_max']} saat", font=dict(size=11, color=INK2))
    fig.add_hline(y=L["mean_kwh_per_meter"], line=dict(color=INK2, width=1, dash="dot"))
    fig.add_annotation(x=100, y=L["mean_kwh_per_meter"], xanchor="right", yanchor="bottom", showarrow=False,
                       text="ortalama", font=dict(size=11, color=INK2))
    style(fig, ytitle="kWh / hane / saat", xtitle="Saatlerin yüzdesi (büyükten küçüğe)", legend=False)
    fig.update_layout(hovermode="x")
    return fig


def fig_perf(D):
    d = D["perf"]
    fig = go.Figure()
    styles = {("pandas", "parquet"): (ORANGE, "solid"), ("pandas", "csv"): (ORANGE, "dash"),
              ("spark", "parquet"): (BLUE, "solid"), ("spark", "csv"): (BLUE, "dash")}
    for (e, f), (c, dash) in styles.items():
        s = d[(d.engine == e) & (d.format == f)].sort_values("rows")
        name = f"{'Spark' if e == 'spark' else 'pandas'} · {'Parquet' if f == 'parquet' else 'CSV'}"
        fig.add_trace(go.Scatter(x=s.rows, y=s.median_s, mode="lines+markers", name=name,
                                 line=dict(color=c, width=2, dash=dash),
                                 marker=dict(size=9, symbol="square" if e == "spark" else "circle",
                                             line=dict(color="white", width=2)),
                                 customdata=np.stack([s.peak_rss_mb], axis=-1),
                                 hovertemplate="%{y:.2f} sn · bellek %{customdata[0]:.0f} MB<extra>" + name + "</extra>"))
    style(fig, ytitle="Süre (sn, medyan, log)", xtitle="Satır sayısı (log)")
    fig.update_xaxes(type="log", tickvals=[1e5, 1e6, 5e6], ticktext=["100K", "1M", "5M"])
    fig.update_yaxes(type="log", tickvals=[0.1, 0.2, 0.5, 1, 2, 5, 10, 20, 50], ticktext=["0,1", "0,2", "0,5", "1", "2", "5", "10", "20", "50"])
    fig.update_layout(hovermode="closest")
    return fig


def fig_perf_mem(D):
    d = D["perf"]
    fig = go.Figure()
    styles = {("pandas", "parquet"): (ORANGE, "solid"), ("pandas", "csv"): (ORANGE, "dash"),
              ("spark", "parquet"): (BLUE, "solid"), ("spark", "csv"): (BLUE, "dash")}
    for (e, f), (c, dash) in styles.items():
        s = d[(d.engine == e) & (d.format == f)].sort_values("rows")
        name = f"{'Spark' if e == 'spark' else 'pandas'} · {'Parquet' if f == 'parquet' else 'CSV'}"
        fig.add_trace(go.Scatter(x=s.rows, y=s.peak_rss_mb / 1024, mode="lines+markers", name=name,
                                 line=dict(color=c, width=2, dash=dash),
                                 marker=dict(size=9, symbol="square" if e == "spark" else "circle",
                                             line=dict(color="white", width=2)),
                                 hovertemplate="%{y:.2f} GB<extra>" + name + "</extra>"))
    style(fig, ytitle="En yüksek bellek (GB)", xtitle="Satır sayısı (log)")
    fig.update_xaxes(type="log", tickvals=[1e5, 1e6, 5e6], ticktext=["100K", "1M", "5M"])
    fig.update_layout(hovermode="closest")
    return fig


# ---------------------------------------------------------------------------
# Sayfa
# ---------------------------------------------------------------------------
def kpis(D) -> list[tuple[str, str, str]]:
    st = D["sd"][D["sd"].stable_panel]
    pm = D["pikM"]
    top = pm["peak_days"]["top10_days"][0]
    hours = st.peak_hour.value_counts()
    tg = D["tahmin"]["gunluk_pik"]["model"]
    return [
        ("Hane", f"{len(D['prof'])}", f"{tr_date(D['sd'].date.min())} – {tr_date(D['sd'].date.max())}"),
        ("Ortalama günlük tüketim", f"{num(st.kwh_per_meter.mean(), 1)} kWh",
         f"hane başına · kış {num(st[st.season == 'winter'].kwh_per_meter.mean(), 1)}, yaz {num(st[st.season == 'summer'].kwh_per_meter.mean(), 1)}"),
        ("En yüksek pik", f"{num(top['peak_kwh_per_meter'], 2)} kWh",
         f"hane başına, 1 saatte · {tr_date(top['date'])}, {top['peak_hour']}:00"),
        ("En sık pik saati", f"{hours.idxmax()}:00", f"oran %{num(hours.max() / hours.sum() * 100, 0)} · {len(st)} günde (GMT)"),
        ("Pik günü", f"{pm['days']['peak_days']}", "en yüksek %10 · hepsi Kasım–Nisan"),
        ("Ertesi gün pik tahmini hatası", f"%{num(tg['pik_hata_yuzde'], 1)}",
         f"pik saati ±1 saat isabet %{num(tg['pik_saati_1saat_icinde'] * 100, 0)} (Öğrenci 4)"),
    ]


SECTIONS = [
    ("tuketim", "Günlük tüketim", "Hane başına günlük elektrik tüketimi. Kışın yükseliyor, yazın düşüyor. Alttaki kaydırıcıyla dönem seçilebilir.",
     fig_daily, "Öğrenci 3 · s06_system_daily"),
    ("pik", "Günlük pik yükü", "Her günün en yüksek saatindeki hane başı yük. Turuncu noktalar en yüksek %10'luk pik günleri.",
     fig_peak, "Öğrenci 5 · s08a_gunluk_pik"),
    ("takvim", "Pik takvimi", "Her kare bir gün. Koyu renk = yüksek pik. Pikler 2012-13 kışında, özellikle Ocak 2013'te toplanıyor.",
     fig_calendar, "Öğrenci 5 · s08a_gunluk_pik"),
    ("profil", "Gün içi tüketim profili", "Hanelerin ortalama saatlik tüketimi, ACORN grubuna göre. Akşam 18:00–21:00 arası en yüksek.",
     fig_profile, "Öğrenci 3 · s06_meter_profile"),
    ("mevsim", "Mevsim ve hane grubu", "Ortalama günlük tüketim. Varlıklı (Affluent) haneler her mevsim daha çok tüketiyor.",
     fig_season_acorn, "Öğrenci 3 · s06_group_summary"),
    ("tahmin", "Pik talep tahmini", "Test dönemi (Eylül 2013 – Şubat 2014): ertesi günün pik yükü, gerçek değer ve tahminler.",
     fig_forecast, "Öğrenci 4 · s07b_gunluk_pik"),
    ("katki", "Pike kim katkı yapıyor?", "Pik günlerinde, sistemin pik saatinde hane tiplerinin payı. Geç akşam pikli haneler pikte paylarından fazla yük taşıyor.",
     fig_contribution, "Öğrenci 5 · s08a_grup_katki"),
    ("sure", "Yük süresi eğrisi", "Yılın tüm saatleri yüke göre büyükten küçüğe sıralı. En yüksek yük çok az saat sürüyor.",
     fig_load_duration, "Öğrenci 5 · s08a_yuk_suresi"),
    ("performans", "Performans: Spark ve pandas", "Aynı pik talep sorgusunun süresi. Küçük veride pandas hızlı; veri büyüdükçe Spark'ın süresi çok daha yavaş artıyor.",
     fig_perf, "Öğrenci 5 · s08b_performans"),
    ("bellek", "Performans: bellek", "Aynı sorgunun en yüksek bellek kullanımı. pandas tüm veriyi belleğe alır; tam veri (167M satır) için ~42-47 GB gerekirdi.",
     fig_perf_mem, "Öğrenci 5 · s08b_performans"),
]

CSS = """
*{box-sizing:border-box} body{margin:0;background:#f7f7f8;color:#191919;font-family:Inter,'Segoe UI',Arial,sans-serif}
header{background:white;border-bottom:1px solid #e6e6e6;padding:20px 32px}
header h1{margin:0;font-size:22px} header p{margin:4px 0 0;color:#666;font-size:14px}
nav{position:sticky;top:0;z-index:5;background:white;border-bottom:1px solid #e6e6e6;padding:8px 32px;display:flex;gap:6px;flex-wrap:wrap}
nav a{color:#666;text-decoration:none;font-size:13px;padding:4px 10px;border-radius:14px;border:1px solid #e6e6e6}
nav a:hover{color:#191919;border-color:#999}
main{max-width:1200px;margin:0 auto;padding:20px 24px 40px}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:12px;margin-bottom:20px}
.kpi{background:white;border:1px solid #e6e6e6;border-radius:8px;padding:14px 16px}
.kpi .l{font-size:12px;color:#666} .kpi .v{font-size:26px;font-weight:600;margin:4px 0} .kpi .s{font-size:12px;color:#666}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:16px}
section{background:white;border:1px solid #e6e6e6;border-radius:8px;padding:16px 16px 6px;margin-bottom:16px;scroll-margin-top:60px}
section.wide{grid-column:1/-1}
section h2{margin:0;font-size:16px} section p.d{margin:4px 0 6px;font-size:13px;color:#666}
section .src{font-size:11px;color:#999;text-align:right;margin:0 0 6px}
footer{max-width:1200px;margin:0 auto;padding:0 24px 30px;font-size:12px;color:#666}
@media(max-width:900px){.grid{grid-template-columns:1fr}}
"""

WIDE = {"tuketim", "pik", "takvim", "tahmin"}


def build(D) -> str:
    parts, first = [], True
    for key, title, desc, fn, src in SECTIONS:
        if fn in (fig_perf, fig_perf_mem) and D["perf"] is None:
            continue
        fig = fn(D)
        div = fig.to_html(full_html=False, include_plotlyjs="inline" if first else False,
                          config={"displaylogo": False, "displayModeBar": False})
        first = False
        parts.append(f'<section id="{key}" class="{"wide" if key in WIDE else ""}"><h2>{html.escape(title)}</h2>'
                     f'<p class="d">{html.escape(desc)}</p>{div}<p class="src">Kaynak: {html.escape(src)}</p></section>')
    k = "".join(f'<div class="kpi"><div class="l">{html.escape(a)}</div><div class="v">{html.escape(b)}</div>'
                f'<div class="s">{html.escape(c)}</div></div>' for a, b, c in kpis(D))
    nav = "".join(f'<a href="#{key}">{html.escape(t)}</a>' for key, t, *_ in SECTIONS
                  if not (key in ("performans", "bellek") and D["perf"] is None))
    return f"""<!DOCTYPE html><html lang="tr"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Enerji Kullanım Dashboard'u</title>
<style>{CSS}</style></head><body>
<header><h1>Enerji Kullanım Dashboard'u</h1>
<p>Londra akıllı sayaç verisi (Low Carbon London, {len(D['prof'])} hane) · Araştırma sorusu: büyük ölçekli tüketim verisinden pik talep önceden tahmin edilebilir mi?</p></header>
<nav>{nav}</nav>
<main><div class="kpis">{k}</div><div class="grid">{''.join(parts)}</div></main>
<footer>Proje 5 — Elektrik Tüketimi Büyük Veri Analitiği. Grafikler ekibin Spark ile ürettiği özet tablolardan
(<code>metrics/</code>) oluşturuldu; abone başı değerler dengeli panel dönemine göre yorumlanmalı (Öğrenci 1 §3).
Saatler GMT. Üretim: <code>python -m src.ogrenci5_pik.s08c_dashboard</code> · {datetime.now():%d.%m.%Y %H:%M}</footer>
</body></html>"""


def main():
    D = load()
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(build(D), encoding="utf-8")
    print(f"Dashboard yazıldı: {OUT}  ({OUT.stat().st_size / 2**20:.1f} MB)")


if __name__ == "__main__":
    main()
