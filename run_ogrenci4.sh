#!/usr/bin/env bash
# Öğrenci 4'ün işlerini tek komutla çalıştırır (Mac, yerel).
#   ./run_ogrenci4.sh notebook   -> Jupyter'i açar, demo notebook'u tarayıcıda gösterir   (sunumda bunu kullan)
#   ./run_ogrenci4.sh kumeleme   -> hane profillerini kümeler                           (~40 sn)
#   ./run_ogrenci4.sh tahmin     -> tahmin modelini eğitir ve test eder                 (~6 dk)
#   ./run_ogrenci4.sh rapor      -> docs/ogrenci4_bulgular.md ve grafikleri yeniden üretir (birkaç sn)
#   ./run_ogrenci4.sh hepsi      -> kumeleme + tahmin + rapor
set -euo pipefail
cd "$(dirname "$0")"

export JAVA_HOME="${JAVA_HOME:-/opt/homebrew/opt/openjdk@17}"   # Spark 3.5 → Java 17
export SPARK_LOCAL_IP=127.0.0.1                                   # ağ uyarısını sustur
PY=.venv/bin/python

if [ ! -x "$PY" ]; then
  echo "Sanal ortam (.venv) yok. README → 'Öğrenci 4: Mac'te yerel çalıştırma' bölümündeki kurulumu yap."; exit 1
fi
if [ ! -d data/ogrenci3_cikti/agg ]; then
  echo "Öğrenci 3'ün tabloları yok: Drive'daki ogrenci3_cikti/agg klasörünü data/ogrenci3_cikti/agg altına aç."; exit 1
fi

case "${1:-notebook}" in
  notebook) exec .venv/bin/jupyter notebook notebooks/ogrenci4_tahmin.ipynb ;;
  kumeleme) $PY -m src.ogrenci4_tahmin.s07a_kumeleme ;;
  tahmin)   $PY -u -m src.ogrenci4_tahmin.s07b_tahmin ;;
  rapor)    $PY -m src.ogrenci4_tahmin.s07c_rapor ;;
  hepsi)    $PY -m src.ogrenci4_tahmin.s07a_kumeleme
            $PY -u -m src.ogrenci4_tahmin.s07b_tahmin
            $PY -m src.ogrenci4_tahmin.s07c_rapor ;;
  *) echo "kullanım: $0 [notebook|kumeleme|tahmin|rapor|hepsi]"; exit 1 ;;
esac
