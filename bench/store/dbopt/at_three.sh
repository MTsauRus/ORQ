#!/usr/bin/env bash
# 2026-11-10: pause the SSD DB re-merge (moved to 14:00) for a mid-point measurement, then resume it.
#  now    lower the merge cap so no new merge starts (running merges finish; SYSTEM STOP MERGES would cancel them)
#  14:00  SYSTEM STOP MERGES on logs_v2 (cancels what is still running), then measure:
#         suite_ph.py (15 min, 41 cases + cursor 10 pages, same terms as the 616-part / 10-part runs)
#         cursor_bench.py (7 days, text / device / index / JSON path, cursor pages of 500)
#  after  restore the 16 GiB cap and SYSTEM START MERGES
set -u
cd "$(dirname "$0")"
LOG=results/merge-progress.log
q() { python -c "import ch,sys; ch.URL='http://127.0.0.1:28123/'; print(ch.q(sys.argv[1]).strip())" "$1"; }
say() { echo "$(date '+%m-%d %H:%M:%S') $*" | tee -a "$LOG"; }
parts() { q "SELECT count() FROM system.parts WHERE database='oht' AND table='logs_v2' AND active FORMAT TSV"; }
until_hm() { while [ "$(date +%H%M)" -lt "$1" ]; do sleep 30; done; }

: # cap lowered immediately (schedule moved to 14:00)
q "ALTER TABLE oht.logs_v2 MODIFY SETTING max_bytes_to_merge_at_max_space_in_pool = 1048576" >/dev/null
say "cap 1 MiB (no new merges); parts=$(parts) merges=$(q "SELECT count() FROM system.merges WHERE table='logs_v2' FORMAT TSV")"
until_hm 1400
q "SYSTEM STOP MERGES oht.logs_v2" >/dev/null
sleep 20
say "14:00 merges stopped; parts=$(parts) merges=$(q "SELECT count() FROM system.merges WHERE table='logs_v2' FORMAT TSV")"
python -u suite_ph.py oht.logs_v2 > results/ssd-mid-compare.jsonl 2> results/ssd-mid-compare.err
say "suite_ph done"
python -u cursor_bench.py mid > results/ssd-cursor-mid.jsonl 2> results/ssd-cursor-mid.err
say "cursor_bench done"
q "ALTER TABLE oht.logs_v2 MODIFY SETTING max_bytes_to_merge_at_max_space_in_pool = 17179869184" >/dev/null
q "SYSTEM START MERGES oht.logs_v2" >/dev/null
say "merges resumed (16 GiB cap)"
