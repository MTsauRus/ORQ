"""OPS-806 · 대시보드 패널 점검 — 모든 패널 쿼리를 관측 서버 Prometheus 에 그대로 던져 빈 패널 · 오류를 찾는다.

화면을 열지 않고 "핵심 패널에 데이터 없음이 없는가"를 확인할 때 쓴다(시험 시작 직후 · 장애 주입 후).

    python infra/observability/grafana/dashgen/probe.py --prometheus http://127.0.0.1:9090 --user grafana --password-file <파일>
    python infra/observability/grafana/dashgen/probe.py ... --state      # 구간 신호등 · 지금 문제 신호만 요약

Grafana 변수는 $host → .*, $device → .*, $__rate_interval → 1m, $__range → --range 로 바꾼다. 출력에 로그 원문은 없다(지표 숫자뿐).
"""
from __future__ import annotations

import argparse
import base64
import json
import sys
import urllib.parse
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import boards  # noqa: E402
from signals import SIGNALS, STAGES, H_ANY  # noqa: E402

STATE_TEXT = {-1: '미배치', 0: '정상', 1: '주의', 2: '위험'}


def query(base: str, auth: str | None, expr: str, timeout: float = 15) -> tuple[str, list]:
    data = urllib.parse.urlencode({'query': expr}).encode()
    req = urllib.request.Request(base.rstrip('/') + '/api/v1/query', data=data, method='POST')
    if auth:
        req.add_header('Authorization', 'Basic ' + auth)
    last = ''
    for _ in range(3):   # Windows 의 일시적 소켓 오류(WinError 10014)는 다시 시도한다
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                body = json.loads(r.read())
            return body.get('status', 'error'), body.get('data', {}).get('result', [])
        except urllib.error.HTTPError as e:
            try:
                return 'error', [json.loads(e.read()).get('error', str(e))]
            except ValueError:
                return 'error', [str(e)]
        except OSError as e:
            last = str(e)
    return 'error', [last]


def first_value(status: str, res: list):
    if status != 'success' or not res or not isinstance(res[0], dict):
        return None
    return float(res[0]['value'][1])


def subst(expr: str, rng: str) -> str:
    for k, v in (('$__rate_interval', '1m'), ('$__range', rng), ('$host', '.*'), ('$device', '.*')):
        expr = expr.replace(k, v)
    return expr


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--prometheus', required=True)
    ap.add_argument('--user')
    ap.add_argument('--password-file')
    ap.add_argument('--range', default='15m', help='$__range 대신 쓸 창(기본 15m)')
    ap.add_argument('--state', action='store_true', help='구간 신호등과 주의·위험 신호만 출력')
    ap.add_argument('--json', action='store_true')
    args = ap.parse_args(argv)
    auth = None
    if args.user:
        pw = Path(args.password_file).read_text(encoding='utf-8').strip() if args.password_file else ''
        auth = base64.b64encode(f'{args.user}:{pw}'.encode()).decode()

    if args.state:
        out = {'stages': {}, 'signals': []}
        for st in STAGES:
            status, res = query(args.prometheus, auth, st.status(H_ANY))
            v = first_value(status, res)
            out['stages'][st.title] = ('오류: ' + str(res[0])) if status != 'success' else (STATE_TEXT.get(int(v), '?') if v is not None else '미배치')
        for s in SIGNALS:
            st_, res = query(args.prometheus, auth, s.state(H_ANY))
            vs, val = query(args.prometheus, auth, s.q(H_ANY))
            state, value = first_value(st_, res), first_value(vs, val)
            if state is not None and state > 0:
                out['signals'].append({'신호': s.title, '상태': STATE_TEXT[int(state)],
                                       '값': round(value, 2) if value is not None else None, '기준': s.rule_text()})
        print(json.dumps(out, ensure_ascii=False, indent=1))
        return 0

    rows, empty, errors = [], 0, 0
    for fname, d in boards.all_boards().items():
        for p in d['panels']:
            for t in p.get('targets', []):
                status, res = query(args.prometheus, auth, subst(t['expr'], args.range))
                kind = 'error' if status != 'success' else ('empty' if not res else 'ok')
                empty += kind == 'empty'
                errors += kind == 'error'
                rows.append({'board': d['uid'], 'panel': p['title'], 'ref': t['refId'], 'result': kind,
                             'series': len(res) if kind != 'error' else 0, 'error': res[0] if kind == 'error' else ''})
    if args.json:
        print(json.dumps(rows, ensure_ascii=False, indent=1))
    else:
        for r in rows:
            if r['result'] != 'ok':
                print(f"{r['result']:5} {r['board']:16} {r['panel']} [{r['ref']}] {r['error']}")
        print(f'queries {len(rows)} · ok {len(rows) - empty - errors} · empty {empty} · error {errors}')
    return 1 if errors else 0


if __name__ == '__main__':
    sys.exit(main())
