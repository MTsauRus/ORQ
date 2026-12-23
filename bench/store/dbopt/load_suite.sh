#!/bin/sh
# usage: load_suite.sh <table> [batch_rows]  — 30 days x 100 vehicles x 120 s, a different seed per day
# (the same seed every day makes days identical apart from time, and ZSTD then compresses across days unrealistically).
T=$1; B=${2:-16000}
cd /c/Users/SSAFY/IdeaProjects/S15P31A508/data/scratch/ohtsim-rs
for d in $(seq 1 30); do
  dd=$(printf '%02d' "$d")
  ./bin/ohtsim.exe --vehicles 100 --profile peak --speed 0 --start 2026-04-${dd}T09:00:00 --duration 120s --seed $((20261100 + d)) \
    --workers 6 --quiet --clickhouse http://127.0.0.1:18123 --ch-database dbopt --ch-table "$T" --ch-batch-rows "$B" \
    --ch-inserts 4 --ch-encoders 6 >/dev/null 2>&1 || echo "fail $T $d"
done
