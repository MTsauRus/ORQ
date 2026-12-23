T=$1
cd /c/Users/SSAFY/IdeaProjects/S15P31A508/data/scratch/ohtsim-rs
for d in $(seq -w 1 30); do
  ./bin/ohtsim.exe --vehicles 100 --profile peak --speed 0 --start 2026-03-${d}T09:00:00 --duration 60s --seed 20261109 \
    --workers 6 --quiet --clickhouse http://127.0.0.1:18123 --ch-database dbopt --ch-table "$T" --ch-batch-rows 16000 --ch-inserts 4 --ch-encoders 6 >/dev/null 2>&1 || echo "fail $d"
done
