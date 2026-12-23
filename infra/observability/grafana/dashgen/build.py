"""OPS-806 · 대시보드 생성기. 신호 정의(signals.py)와 배치(boards.py)에서 Grafana JSON · 규칙 파일을 만든다.

    python infra/observability/grafana/dashgen/build.py            # 대시보드 JSON 갱신
    python infra/observability/grafana/dashgen/build.py --check    # 커밋된 JSON 이 생성 결과와 같은지(다르면 exit 1)
    python infra/observability/grafana/dashgen/build.py --rules out.yml   # 모든 PromQL 을 기록 규칙으로(promtool check rules 로 문법 검사)

생성된 JSON 은 손으로 고치지 않는다(다음 생성 때 덮인다). Grafana 는 OPS-811 provisioning 으로 dashboards/*.json 을 10초마다 다시 읽는다.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[3]
sys.path.insert(0, str(HERE))

import boards  # noqa: E402
from signals import SIGNALS, STAGES, H_ANY  # noqa: E402

OUT_DIR = HERE.parent / 'dashboards'
GRAFANA_VARS = {'$__rate_interval': '1m', '$__range': '1h', '$host': '.*', '$device': '.*'}


def render(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, indent=2) + '\n'


def all_exprs(dashboards: dict):
    """(이름, PromQL) — 대시보드 쿼리 전부 + 신호 값 · 상태 + 구간 신호등. Grafana 변수는 검사용 값으로 바꾼다."""
    out = []
    for fname, d in dashboards.items():
        for p in d['panels']:
            for t in p.get('targets', []):
                out.append((f'{d["uid"]}:{p["id"]}:{t["refId"]}', t['expr']))
        for a in d['annotations']['list']:
            if a.get('expr'):
                out.append((f'{d["uid"]}:annotation', a['expr']))
    for s in SIGNALS:
        out.append((f'signal:{s.id}:value', s.q(H_ANY)))
        out.append((f'signal:{s.id}:state', s.state(H_ANY)))
    for st in STAGES:
        out.append((f'stage:{st.id}:status', st.status(H_ANY)))
    subst = []
    for name, e in out:
        for k, v in GRAFANA_VARS.items():
            e = e.replace(k, v)
        subst.append((name, e))
    return subst


def rules_yaml(dashboards: dict) -> str:
    lines = ['# OPS-806 · 문법 검사용(생성물). promtool check rules 로 PromQL 을 파싱한다. 운영 규칙이 아니다.', 'groups:',
             '  - name: ops806-syntax', '    rules:']
    for i, (name, e) in enumerate(all_exprs(dashboards)):
        rec = 'ops806:' + re.sub(r'[^a-zA-Z0-9_:]', '_', name) + f':{i}'
        lines.append(f'      - record: {rec}')
        lines.append('        expr: ' + json.dumps(e, ensure_ascii=False))
    return '\n'.join(lines) + '\n'


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--check', action='store_true', help='생성 결과와 커밋된 파일이 같은지만 본다')
    ap.add_argument('--rules', help='모든 PromQL 을 기록 규칙 파일로 쓴다(문법 검사용)')
    args = ap.parse_args(argv)
    dashboards = boards.all_boards()
    if args.rules:
        Path(args.rules).write_text(rules_yaml(dashboards), encoding='utf-8')
        print(f'rules: {args.rules} ({len(all_exprs(dashboards))} exprs)')
        return 0
    expected = {OUT_DIR / f: render(d) for f, d in dashboards.items()}
    if args.check:
        stale = [p for p, text in expected.items() if not p.exists() or p.read_text(encoding='utf-8') != text]
        extra = [p for p in OUT_DIR.glob('0[1-9]-*.json') if p not in expected]
        for p in stale:
            print(f'다름: {p.relative_to(REPO)}')
        for p in extra:
            print(f'생성기에 없는 파일: {p.relative_to(REPO)}')
        print('check:', 'OK' if not stale and not extra else 'FAIL')
        return 0 if not stale and not extra else 1
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for p, text in expected.items():
        p.write_text(text, encoding='utf-8', newline='\n')
        print(f'wrote {p.relative_to(REPO)}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
