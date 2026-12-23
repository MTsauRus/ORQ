#!/usr/bin/env bash
# Let the merges that are running now finish, start no new ones, then stop the SSD DB cleanly so the work can go on
# tomorrow. The 64 GiB cap is put back just before the stop, so the next `docker start` resumes merging by itself.
# Stops early (merges stopped, DB stopped) on new kernel I/O errors or failed merges (T7 USB drops).
#   bash stop_after_wave.sh
set -u
cd "$(dirname "$0")"
LOG=results/merge-progress.log
q() { python -c "import ch,sys; ch.URL='http://127.0.0.1:28123/'; print(ch.q(sys.argv[1]).strip())" "$1"; }
say() { echo "$(date '+%m-%d %H:%M:%S') $*" | tee -a "$LOG"; }
ioerr() { wsl.exe -d docker-desktop -- sh -c "dmesg | grep -cE 'I/O error|device offline'" 2>/dev/null | tr -dc '0-9'; }
# POWER_OFF_BY=HHMM: whatever happens, stop and power off once this local time passes (same night, before noon).
deadline_passed() { [ -n "${POWER_OFF_BY:-}" ] && [ "$(date +%H%M)" -ge "$POWER_OFF_BY" ] && [ "$(date +%H)" -lt 12 ]; }
stopdb() { docker stop -t 120 oht-db-clickhouse-1 >/dev/null 2>&1; docker rm -f oht-dropcache >/dev/null 2>&1; }
# POWER_OFF=1: after the DB stop, shut WSL down (detaches the VHDX cleanly) and power the PC off in 2 minutes.
# Cancel with `shutdown /a` within that window. No /f, so apps with unsaved work can still hold the shutdown.
poweroff() {
  [ "${POWER_OFF:-0}" = 1 ] || return 0
  wsl.exe --shutdown >/dev/null 2>&1
  say "stop-after-wave: WSL shut down; Windows shutdown in 120 s (cancel: shutdown /a)"
  # POWER_OFF_FORCE=1 adds /f: apps are closed without waiting (unsaved work is lost). User asked for it 2026-11-11.
  if [ "${POWER_OFF_FORCE:-0}" = 1 ]; then
    shutdown.exe //s //f //t 120 //c "OHT SSD DB merge wave done; DB and WSL stopped. Forced shutdown. Cancel with: shutdown /a" >/dev/null 2>&1
  else
    shutdown.exe //s //t 120 //c "OHT SSD DB merge wave done; DB and WSL stopped. Cancel with: shutdown /a" >/dev/null 2>&1
  fi
}

io0=$(ioerr); io0=${io0:-0}
started=$(q "SELECT toString(now()) FORMAT TSV")
q "ALTER TABLE oht.logs_v2 MODIFY SETTING max_bytes_to_merge_at_max_space_in_pool = 1048576" >/dev/null
say "stop-after-wave: cap 1 MiB (running merges finish, no new ones)"
idle=0; down=0
while true; do
  if deadline_passed; then
    q "SYSTEM STOP MERGES oht.logs_v2" >/dev/null 2>&1
    q "ALTER TABLE oht.logs_v2 MODIFY SETTING max_bytes_to_merge_at_max_space_in_pool = 68719476736" >/dev/null 2>&1
    stopdb
    say "stop-after-wave: deadline $POWER_OFF_BY reached; merges stopped (unfinished ones are redone next start); DB stopped"
    poweroff
    exit 2
  fi
  io=$(ioerr); io=${io:-0}
  failed=$(q "SELECT count() FROM system.part_log WHERE event_time >= toDateTime('$started') AND database='oht' AND table='logs_v2' AND event_type='MergeParts' AND error NOT IN (0, 236) FORMAT TSV" 2>/dev/null)
  if [ "$io" -gt "$io0" ] || [ "${failed:-0}" -gt 0 ]; then
    q "SYSTEM STOP MERGES oht.logs_v2" >/dev/null 2>&1
    q "ALTER TABLE oht.logs_v2 MODIFY SETTING max_bytes_to_merge_at_max_space_in_pool = 68719476736" >/dev/null 2>&1
    stopdb
    say "stop-after-wave: disk/merge errors (I/O errors $io0 -> $io, failed merges ${failed:-?}); DB stopped (check the T7, e2fsck)"
    poweroff
    exit 1
  fi
  out=$(q "SELECT (SELECT count() FROM system.parts WHERE database='oht' AND table='logs_v2' AND active), (SELECT count() FROM system.merges WHERE database='oht' AND table='logs_v2') FORMAT TSV" 2>/dev/null) || {
    down=$((down + 1))
    say "stop-after-wave: DB not answering ($down/3)"
    if [ $down -ge 3 ]; then
      stopdb
      say "stop-after-wave: DB unreachable for ~6 min (T7 drop?); DB stopped (check the T7, e2fsck)"
      poweroff
      exit 1
    fi
    sleep 120; continue; }
  down=0
  read -r parts merges <<<"$(echo "$out" | tr '\t' ' ')"
  say "stop-after-wave: parts=$parts merges=$merges"
  if [ "$merges" = 0 ]; then idle=$((idle + 1)); else idle=0; fi
  if [ $idle -ge 2 ]; then
    q "ALTER TABLE oht.logs_v2 MODIFY SETTING max_bytes_to_merge_at_max_space_in_pool = 68719476736" >/dev/null
    sleep 3
    stopdb
    say "stop-after-wave: wave done at $parts parts; cap back to 64 GiB; DB stopped. Next: docker start oht-db-clickhouse-1 (merges resume)"
    poweroff
    exit 0
  fi
  sleep 300
done
