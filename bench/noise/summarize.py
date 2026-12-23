"""BUF-304 측정 결과(bench/results/buf304/*.json)를 커밋용 요약으로 줄인다. 장비별 세부는 빼고 숫자만 남긴다.

  python summarize.py --in /res --out /out    → /out/summary.json, /out/summary.md, /out/e2e-<run>.json
"""

import argparse
import glob
import json
import os

ORDER = ['M1', 'M2', 'M3', 'M4', 'M5']


def pct(x):
    return '—' if x is None else f'{x * 100:.2f}%'


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--in', dest='src', required=True)
    ap.add_argument('--out', required=True)
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)

    sets = []
    for p in sorted(glob.glob(os.path.join(a.src, 'm*.json'))):
        r = json.load(open(p, encoding='utf-8'))
        r.pop('per_device_hour', None)
        for e in r['episodes']:
            e.pop('per_device', None)
        r['by_type'] = [t for t in r['by_type'] if t['line_share'] and t['line_share'] >= 0.0001] + \
            [{'event': '(0.01% 미만 나머지)', 'lines': sum(t['lines'] for t in r['by_type']
                                                       if not t['line_share'] or t['line_share'] < 0.0001)}]
        sets.append(r)
    sets.sort(key=lambda r: ORDER.index(r['label'][:2]) if r['label'][:2] in ORDER else 9)
    e2e = {}
    for p in glob.glob(os.path.join(a.src, 'e2e-*.json')):
        r = json.load(open(p, encoding='utf-8'))
        e2e[r['run']] = r
        with open(os.path.join(a.out, os.path.basename(p)), 'w', encoding='utf-8') as f:
            json.dump(r, f, ensure_ascii=False, indent=1)
    with open(os.path.join(a.out, 'summary.json'), 'w', encoding='utf-8') as f:
        json.dump({'datasets': sets}, f, ensure_ascii=False, indent=1)

    md = ['# BUF-304 노이즈 비중 측정 요약', '',
          '규칙 `' + (sets[0]['rules_version'] if sets else '?') + '`(backend/src/main/resources/noise-rules.json). '
          '줄 = 줄 수, 원문 = 줄바꿈 제외 바이트, zstd = 분류별로 이어 붙여 zstd(3)로 압축한 바이트. '
          '생성 로그는 data/scratch/BUF-304/에만 있다.', '',
          '| 데이터셋 | 조건 | 줄 | 대당 줄/초 | 노이즈 줄 | 노이즈 원문 | 노이즈 zstd | 주기 줄 | 반복 줄 | 대기 구간 |',
          '|---|---|---:|---:|---:|---:|---:|---:|---:|---|']
    for r in sets:
        b = r['by_class']
        ep = next((e for e in r['episodes'] if e.get('episodes')), None)
        eps = (f"{ep['episodes']:,}회 · 중앙 {ep['lines_per_episode_median']}줄 · 최장 {ep['duration_ms_max'] / 1000:.1f}초"
               if ep else '없음')
        md.append(f"| {r['label']} | {r['condition']} | {r['lines']:,} | {r['lines_per_device_s']} | "
                  f"{pct(r['noise']['line_share'])} | {pct(r['noise']['byte_share'])} | {pct(r['noise']['zstd_share'])} | "
                  f"{pct(b['periodic']['line_share'])} | {pct(b['repeat']['line_share'])} | {eps} |")
    md += ['', '## 규칙 밖인데 줄 비중 0.1% 이상인 종류(규칙 재검토 후보)', '']
    for r in sets:
        c = ', '.join(f"`{t['event']}` {t['level']} {pct(t['line_share'])}" for t in r['candidates_not_in_rules'])
        md.append(f"- {r['label']}: {c or '없음'}")
    for run, r in e2e.items():
        md += ['', f'## end-to-end `{run}`', '']
        for k in ('E1_identity', 'E2_classes', 'E3_E4_partition_raw', 'E6_edge_cases'):
            md.append(f"- {k}: ok={r[k].get('ok')}")
        v = r['E7_default_view']['median']
        md.append(f"- E7 limit 500(중앙값): 전부 {v['include_span_s']}초(신호 {v['include_signal_rows']}줄) → "
                  f"숨김 {v['exclude_span_s']}초")
        for name, x in r['E8_cost']['clickhouse_direct'].items():
            md.append(f"- E8 ClickHouse {name}: 중앙 {x['duration_ms_median']}ms, 읽은 바이트 {x['read_bytes']:,}")
        for name, x in r['E8_cost']['api_wall'].items():
            md.append(f"- E8 API {name}: 중앙 {x['ms_median']}ms")
        for c, x in r['E9_storage']['by_class'].items():
            if 'share_of_split_sum' in x:
                md.append(f"- E9 {c}: 압축 후 {x['compressed_bytes']:,}B ({pct(x['share_of_split_sum'])})")
    with open(os.path.join(a.out, 'summary.md'), 'w', encoding='utf-8') as f:
        f.write('\n'.join(md) + '\n')
    print('\n'.join(md))


if __name__ == '__main__':
    main()
