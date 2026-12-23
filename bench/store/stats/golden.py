"""stats_bench(--keep-agg) 결과 × StatsHarness(실제 search() 목록 + 집계 A) 결과 대조."""
import json, sys
from datetime import datetime, timezone
tool = {c['id']: c for c in json.load(open(sys.argv[1]))['cases']}
har = {r['name']: r for r in json.load(open(sys.argv[2]))}
def nb(b): return {datetime.fromisoformat(k.replace('Z', '+00:00')).astimezone(timezone.utc).isoformat(): v[:2] for k, v in b.items()}
ok = bad = 0
for cid, c in tool.items():
    h = har.get(cid)
    if not h or 'agg' not in c: print(cid, 'N/A', c.get('verdict')); continue
    if 'exception' in h: print(cid, 'HARNESS ERROR', h['exception']); bad += 1; continue
    failed = c['track'] == 'failed'
    for src in ('list', 'statsA'):
        x = h[src]
        exp = {'total': x['total'], 'devices': {k: v[:1] if failed else v[:2] for k, v in x['devices'].items()}, 'buckets': nb({k: v if not failed else v + [None] for k, v in x['buckets'].items()})}
        got = {'total': c['agg']['total'], 'devices': {k: v[:1] if failed else v[:2] for k, v in c['agg']['devices'].items()}, 'buckets': nb({k: v if not failed else v[:1] + [None] for k, v in c['agg']['buckets'].items()})}
        if failed: exp['reasons'] = x['reasons']; got['reasons'] = c['agg']['reasons']
        else: exp['errors'] = x['errors']; got['errors'] = c['agg']['errors']
        if exp == got: ok += 1
        else:
            bad += 1; print(cid, src, 'MISMATCH', {k: (exp[k], got[k]) for k in exp if exp[k] != got[k]})
print('match', ok, 'mismatch', bad)
