import json, sys
import search as S
end = '2026-03-30 00:01:00'
def win(sec):
    return f"event_time >= toDateTime64('{end}', 3, 'UTC') - INTERVAL {sec} SECOND AND event_time <= toDateTime64('{end}', 3, 'UTC')"
cases = {'all_1h': win(3600), 'all_7d': win(604800), 'all_30d': win(2592000),
         'final_list_1h': ('final', win(3600)), 'final_count_1h': ('count', win(3600))}
S.cases = lambda _p: cases
for t in sys.argv[1].split(','):
    for mode in ({}, {'do_not_merge_across_partitions_select_final': 1}):
        if mode and t == 'dbopt.m0': continue
        print(json.dumps({'table': t, 'settings': mode, 'cases': S.bench(t, {}, {**S.BASE, **mode}, reps=3)}), flush=True)
