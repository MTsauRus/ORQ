"""Search cases on the SSD DB (oht.logs_v2, ~19 B physical rows). Windows end at the last event_time."""
import json, sys
import ch
ch.URL = 'http://127.0.0.1:28123/'
import search as S
from ch import rows

T = 'oht.logs_v2'
end = '2027-02-04 14:00:00'
def win(sec):
    return f"event_time >= toDateTime64('{end}', 3, 'UTC') - INTERVAL {sec} SECOND AND event_time <= toDateTime64('{end}', 3, 'UTC')"
# terms from the last minute
S.FROM = None
p = {}
p['dev'] = rows(f"SELECT device_id FROM {T} WHERE {win(60)} GROUP BY device_id ORDER BY device_id LIMIT 1 OFFSET 7")[0]['device_id']
w = rows(f"""SELECT w, count() c FROM (SELECT arrayJoin(splitByWhitespace(search_text)) w FROM {T} WHERE {win(300)})
             WHERE lengthUTF8(w) >= 5 GROUP BY w ORDER BY c, w LIMIT 1""")
p['rare'] = w[0]['w']
p['common2'] = rows(f"""SELECT substringUTF8(w,1,2) s, count() c FROM (SELECT arrayJoin(splitByWhitespace(search_text)) w FROM {T} WHERE {win(60)})
             WHERE lengthUTF8(w) >= 2 GROUP BY s ORDER BY c DESC, s LIMIT 1""")[0]['s']
e = rows(f"SELECT err_text FROM {T} WHERE {win(3600)} AND err_text IS NOT NULL AND lengthUTF8(err_text) >= 8 LIMIT 1")
p['msg'] = e[0]['err_text'][2:7] if e else 'zzzz'
ty = rows(f"SELECT type, count() c FROM {T} WHERE {win(3600)} AND is_error = 1 GROUP BY type ORDER BY c DESC LIMIT 1")
p['etype'] = ty[0]['type'] if ty else 'X/Y'
esc = S.esc
cases = {}
for label, sec in (('5m', 300), ('1h', 3600), ('1d', 86400), ('7d', 604800)):
    t = win(sec)
    cases[f'all_{label}'] = t
    cases[f'text_rare_{label}'] = f"{t} AND search_text LIKE '%{esc(p['rare'])}%'"
    cases[f'text_common2_{label}'] = f"{t} AND search_text LIKE '%{esc(p['common2'])}%'"
    cases[f'type_errors_{label}'] = f"{t} AND type IN ['{p['etype']}'] AND is_error = 1"
    cases[f'dev1_{label}'] = f"{t} AND device_id IN ['{p['dev']}']"
cases['message_1d'] = f"{win(86400)} AND (err_text LIKE '%{esc(p['msg'])}%' OR reason LIKE '%{esc(p['msg'])}%')"
cases['final_list_1h'] = ('final', win(3600))
cases['final_dev1_1d'] = ('final', f"{win(86400)} AND device_id IN ['{p['dev']}']")
cases['final_count_1h'] = ('count', win(3600))
S.cases = lambda _p: cases
S.BASE['max_execution_time'] = 120
res = S.bench(T, p, S.BASE, reps=int(sys.argv[1]) if len(sys.argv) > 1 else 3)
print(json.dumps(res, ensure_ascii=False))
