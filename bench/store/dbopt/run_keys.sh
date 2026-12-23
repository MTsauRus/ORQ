#!/usr/bin/env bash
# STO-412: same 5 dense minutes (15:10-15:15) under three sort keys, one after another (the T7 is write-bound).
cd "$(dirname "$0")"
for spec in "oht.logs_v2_t|event_time, device_id, source, offset" "oht.logs_v2_a|device_id, event_time, source, offset" "oht.logs_v2_c|device_id, source, offset"; do
  DST="${spec%%|*}" KEY="${spec#*|}" python -u copy_key.py
done
echo "all copies done $(date '+%H:%M')"
