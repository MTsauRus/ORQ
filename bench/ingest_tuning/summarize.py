"""Generate a compact measurement table from actual completed cases."""
import json
import pathlib

ROOT=pathlib.Path(__file__).resolve().parents[2]
OUT=ROOT/'data/scratch/INGEST-TUNING-1102'
rows=[]
for p in sorted((OUT/'results').glob('*/summary.json')):
    s=json.loads(p.read_text())
    c=json.loads((p.parent/'configuration.json').read_text())['config']
    rows.append({'label':p.parent.name,'config':c,'summary':s,'excluded':(p.parent/'excluded.json').exists()})
(OUT/'all-results.json').write_text(json.dumps(rows,indent=2),encoding='utf-8')
lines=['| Case | GC / heap MiB | request / bytes MiB | clients / batch rows | rows/s | success p95 ms | busy % | GC seconds | excluded |',
       '|---|---|---|---|---:|---:|---:|---:|---|']
for r in rows:
    s,c=r['summary'],r['config']
    lines.append(f"| {r['label']} | {c['gc']} / {c['heap']} | {c['requests']} / {c['bytes_mib']} | {c['clients']} / {c['lines']} | {s['accepted_records_per_s']:,.0f} | {s['success_latency_ms']['p95']:,.1f} | {s['busy_pct']:.2f} | {s['gc_pause_seconds']:.3f} | {r['excluded']} |")
(OUT/'measurements.md').write_text('\n'.join(lines)+'\n',encoding='utf-8')
print('\n'.join(lines))
