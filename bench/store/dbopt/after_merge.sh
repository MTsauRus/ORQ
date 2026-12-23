#!/usr/bin/env bash
# Wait until the SSD DB re-merge (2 GiB cap -> 16 GiB) settles, fill the new stored_at index on old parts,
# then rerun the earlier search tests on oht.logs_v2 so they can be compared with the 616-part results.
# Settled = no running merges on logs_v2 and the same active part count for 3 checks in a row (5 minutes apart).
# Read-only except MATERIALIZE INDEX. Progress: results/merge-progress.log. Outputs: results/ssd-merged-*.
#   bash after_merge.sh
set -u
cd "$(dirname "$0")"
LOG=results/merge-progress.log
q() { python -c "import ch,sys; ch.URL='http://127.0.0.1:28123/'; print(ch.q(sys.argv[1]).strip())" "$1"; }
say() { echo "$(date '+%m-%d %H:%M:%S') $*" | tee -a "$LOG"; }

stable=0; last=-1; fails=0
# T7 USB drops show up as kernel I/O errors and failed merges, and every merge then stops at once (11-10 21:47).
# "No merges + same part count" alone would look like a finished merge, so check both before trusting it.
ioerr() { wsl.exe -d docker-desktop -- sh -c "dmesg | grep -c 'I/O error'" 2>/dev/null | tr -dc '0-9'; }
io0=$(ioerr); io0=${io0:-0}
started=$(q "SELECT toString(now()) FORMAT TSV")
while true; do
  io=$(ioerr); io=${io:-0}
  failed=$(q "SELECT count() FROM system.part_log WHERE event_time >= toDateTime('$started') AND database='oht' AND table='logs_v2' AND event_type='MergeParts' AND error NOT IN (0, 236) FORMAT TSV" 2>/dev/null)
  if [ "$io" -gt "$io0" ] || [ "${failed:-0}" -gt 0 ]; then
    q "SYSTEM STOP MERGES oht.logs_v2" >/dev/null 2>&1
    say "disk/merge errors (kernel I/O errors $io0 -> $io, failed merges ${failed:-?}); merges stopped, no measurement (check the T7)"
    exit 1
  fi
  if ! out=$(q "SELECT (SELECT count() FROM system.parts WHERE database='oht' AND table='logs_v2' AND active), (SELECT count() FROM system.merges WHERE database='oht' AND table='logs_v2'), (SELECT formatReadableSize(sum(total_size_bytes_compressed)) FROM system.merges WHERE table='logs_v2') FORMAT TSV" 2>/dev/null); then
    fails=$((fails + 1)); say "DB not answering ($fails)"
    [ $fails -ge 6 ] && { say "DB down for 30 minutes; stopping (check the T7 SSD)"; exit 1; }
    sleep 300; continue
  fi
  fails=0
  read -r parts merges size <<<"$(echo "$out" | tr '\t' ' ')"
  say "parts=$parts merges=$merges merging=$size"
  if [ "$merges" = 0 ] && [ "$parts" = "$last" ]; then stable=$((stable + 1)); else stable=0; fi
  last=$parts
  [ $stable -ge 2 ] && break
  sleep 300
done
say "merge settled at $parts parts"

say "materialize st_minmax, level_set (008)"
q "ALTER TABLE oht.logs_v2 MATERIALIZE INDEX st_minmax" >/dev/null
q "ALTER TABLE oht.logs_v2 MATERIALIZE INDEX level_set" >/dev/null
while [ "$(q "SELECT count() FROM system.mutations WHERE database='oht' AND table='logs_v2' AND NOT is_done FORMAT TSV")" != 0 ]; do sleep 60; done
say "st_minmax done"
# MEASURE=0: stop after the merge and MATERIALIZE INDEX (no search suites).
[ "${MEASURE:-1}" = 0 ] && { say "MEASURE=0: done without measurements"; exit 0; }
{
  for ignore in 0 1; do
    s=""; [ $ignore = 1 ] && s=" SETTINGS ignore_data_skipping_indices='st_minmax'"
    echo "== live tail lookup, ignore st_minmax=$ignore"
    q "EXPLAIN indexes=1 SELECT count() FROM oht.logs_v2 WHERE stored_at >= now64(3) - INTERVAL 10 SECOND$s FORMAT TSVRaw" | grep -E "Name:|Parts:|Granules:"
  done
} > results/ssd-merged-stored-at-explain.txt 2>&1

say "suite_ph (15 min, 41 cases) on merged logs_v2"
python -u suite_ph.py oht.logs_v2 > results/ssd-merged-compare.jsonl 2> results/ssd-merged-compare.err
say "pages (limit 500, 7 days)"
for c in carrier_exact text_rare_word message; do
  python -u pages.py "$c" >> results/ssd-merged-pages.jsonl 2>> results/ssd-merged-pages.err
done
say "sliced stage 1"
cp results/ssd-sliced-stage1.json results/.sliced-616.bak
python -u sliced.py > results/ssd-merged-sliced.txt 2>&1
mv results/ssd-sliced-stage1.json results/ssd-merged-sliced-stage1.json
mv results/.sliced-616.bak results/ssd-sliced-stage1.json
say "suite_ssd (1 h / 3 h windows, paging)"
python -u suite_ssd.py 1 > results/ssd-merged-suite.json 2> results/ssd-merged-suite.err
say "all done"
