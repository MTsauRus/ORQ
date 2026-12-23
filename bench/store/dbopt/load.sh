#!/bin/sh
# usage: load.sh <table>   — 4 days x 100 vehicles x 563 s (about 10 M rows), 16k-row INSERTs like the Rust store
T=$1
cd /c/Users/SSAFY/IdeaProjects/S15P31A508/data/scratch/ohtsim-rs
for d in 05 06 07 08; do
  ./bin/ohtsim.exe --vehicles 100 --profile peak --speed 0 --start 2026-01-${d}T09:00:00 --duration 563s --seed 20261109 \
    --workers 6 --quiet --report --clickhouse http://127.0.0.1:18123 --ch-database dbopt --ch-table "$T" \
    --ch-batch-rows 16000 --ch-inserts 4 --ch-encoders 6 2>&1 | grep -E "rows|fail|error|inserted" | tail -2
done
