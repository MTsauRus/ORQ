import json, sys
import ch
ch.URL = 'http://127.0.0.1:28123/'
import search as S
T = 'oht.logs_v2'
end = '2027-02-04 14:00:00'
def win(sec):
    return f"event_time >= toDateTime64('{end}', 3, 'UTC') - INTERVAL {sec} SECOND AND event_time <= toDateTime64('{end}', 3, 'UTC')"
cases = {'all_1h': win(3600), 'all_7d': win(604800), 'final_list_1h': ('final', win(3600)), 'final_count_1h': ('count', win(3600))}
S.cases = lambda _p: cases
for mode in json.loads(sys.argv[1]):
    st = {**S.BASE, 'max_execution_time': 300, **mode}
    print(json.dumps({'settings': mode, 'cases': S.bench(T, {}, st, reps=2)}, ensure_ascii=False), flush=True)
