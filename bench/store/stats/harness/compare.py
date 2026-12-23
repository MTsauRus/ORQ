"""cases.json(기대값) × res-cases.json(목록 · 집계 A · B · 변형)을 비교해 표로 낸다. 시간 칸 계약(채우기 · 자르기 · 200칸)도 검사."""
import json, sys
from datetime import datetime, timezone

cases = {c['name']: c for c in json.load(open(sys.argv[1]))}
res = json.load(open(sys.argv[2]))
MAX_BUCKETS = 200


def ms(iso):
    return int(datetime.fromisoformat(iso.replace('Z', '+00:00')).timestamp() * 1000)


def norm_iso(iso):  # 'YYYY-..T..:..:..(.fff)Z' 비교용
    return datetime.fromtimestamp(ms(iso) / 1000, timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')


def contract_buckets(frm, to, bucket_ms, raw):
    """계약 §3-2: epoch 정렬 칸, 빈 칸 0, 첫·끝 칸은 [from,to)로 자름, 200칸 이하."""
    f, t = ms(frm), ms(to)
    first = f // bucket_ms * bucket_ms
    n = -(-(t - first) // bucket_ms)
    if n > MAX_BUCKETS: return None, n
    rawm = {ms(k): v for k, v in raw.items()}
    out = []
    for i in range(n):
        s = first + i * bucket_ms
        v = rawm.get(s, [0, 0])
        out.append({'start': max(s, f), 'end': min(s + bucket_ms, t), 'total': v[0], 'errors': v[1] if len(v) > 1 else None})
    extra = set(rawm) - {first + i * bucket_ms for i in range(n)}
    return out, extra


rows = []
for r in res:
    c = cases.get(r['name']) or {'expect': {}, 'track': 'stored', 'bucket_s': 60, 'request': {}}
    exp, failed = c['expect'], c['track'] == 'failed'
    problems = []
    if 'exception' in r:
        rows.append((r['name'], 'FAIL', r['exception'])); continue
    L, A, B = r['list'], r['statsA'], r['statsB']
    if r.get('list_duplicate_identity'): problems.append('목록 페이지에 같은 identity 중복')
    if L != A: problems.append('목록≠집계A')
    if A != B: problems.append('A≠B')
    # 합계 불변식(A)
    if sum(v[0] for v in A['devices'].values()) != A['total']: problems.append('장비 합≠total')
    if sum(v[0] for v in A['buckets'].values()) != A['total']: problems.append('칸 합≠total')
    if not failed:
        if sum(v[1] for v in A['devices'].values()) != A['errors']: problems.append('장비 오류 합≠errors')
        if sum(v[1] for v in A['buckets'].values()) != A['errors']: problems.append('칸 오류 합≠errors')
    else:
        if sum(A.get('reasons', {}).values()) != A['total']: problems.append('사유 합≠total')
    # 손으로 정한 기대값
    for k in ('total', 'errors'):
        if k in exp and A.get(k) != exp[k]: problems.append(f'{k} 기대 {exp[k]} 실제 {A.get(k)}')
    if 'last_error_at' in exp and (A.get('last_error_at') and norm_iso(A['last_error_at'])) != norm_iso(exp['last_error_at']):
        problems.append(f"last_error_at 기대 {exp['last_error_at']} 실제 {A.get('last_error_at')}")
    if 'devices' in exp:
        got = {k: v[:2] for k, v in A['devices'].items()}
        if got != {k: v for k, v in exp['devices'].items()}: problems.append(f"devices 기대 {exp['devices']} 실제 {got}")
    if 'reasons' in exp and A.get('reasons') != exp['reasons']: problems.append(f"reasons 기대 {exp['reasons']} 실제 {A.get('reasons')}")
    bms = c['bucket_s'] * 1000
    cb, extra = contract_buckets(c['request']['from'], c['request']['to'], bms, A['buckets']) if c['request'] else (None, None)
    if c['request']:
        if cb is None: problems.append(f'칸 수 {extra} > {MAX_BUCKETS}')
        else:
            if extra: problems.append(f'계약 칸 밖의 집계 칸 {sorted(extra)}')
            if sum(b['total'] for b in cb) != A['total']: problems.append('채운 칸 합≠total')
            if cb[0]['start'] != ms(c['request']['from']) or cb[-1]['end'] != ms(c['request']['to']): problems.append('첫/끝 칸 자르기 오류')
    if 'buckets' in exp:
        rawm = {ms(k): v[0] for k, v in A['buckets'].items()}
        for k, v in exp['buckets'].items():
            if rawm.get(ms(k), 0) != v: problems.append(f'칸 {k} 기대 {v} 실제 {rawm.get(ms(k), 0)}')
    var = []
    for vn in ('variant_prewhere_if_final_1', 'variant_exact_mode_0'):
        if r[vn] != A: var.append(vn.replace('variant_', '') + f" total {r[vn]['total']}≠{A['total']}")
    rows.append((r['name'], 'PASS' if not problems else 'FAIL', '; '.join(problems), '; '.join(var), A['total'], A.get('errors'), r['list_pages']))

for x in rows: print('\t'.join(str(v) for v in x))
print('PASS', sum(1 for x in rows if x[1] == 'PASS'), 'FAIL', sum(1 for x in rows if x[1] == 'FAIL'), 'variant-diff', sum(1 for x in rows if len(x) > 3 and x[3]))
