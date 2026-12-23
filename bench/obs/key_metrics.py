#!/usr/bin/env python3
"""QA-916 · 실험별 핵심 지표 10개의 평균 · 상한 기록과 실험끼리 비교. 표준 라이브러리만 쓴다.

지표 정의는 infra/observability/grafana/dashgen/keymetrics.py 하나다(08 대시보드와 같은 식).

사용 (프로젝트 루트):
  python bench/obs/key_metrics.py record --run data/scratch/QA-915/launcher-logs/<ns>-run.json --label spring-2000
  python bench/obs/key_metrics.py record --start 2026-11-03T04:39:26Z --end 2026-11-03T04:45:36Z --label rust-2000 --note "store writers 4"
  python bench/obs/key_metrics.py record --last 30m --label smoke --skip-warmup 2m
  python bench/obs/key_metrics.py compare data/key-metrics/spring-2000_*.json data/key-metrics/rust-2000_*.json
  python bench/obs/key_metrics.py summary          # 요약 파일만 다시 만든다

- record: 구간의 10개 지표를 15초 간격으로 읽어 **활동 칸**의 평균 · 상한을 구한다(유실은 전체 구간 합계).
  data/key-metrics/<label>_<시각>.json 에 남기고 Markdown 표를 출력한 뒤 요약 파일을 다시 만든다.
- 활동 칸: 수신(Kafka 기록) 또는 저장(DB 행)이 그 구간 최대의 5% 이상인 15초 칸(바닥값을 뺀 뒤). 놀던 칸을 빼야
  구간을 어떻게 잡든 평균이 같은 뜻이 된다.
  생성 구간만 자르면 평균이 반으로, 소진 대기까지 넣으면 놀던 시간만큼 깎인다. 서버 지표가 없으면 발생 구간 칸을 쓴다.
- 구간: --run 이면 measurement(발생 시작 ~ 소진 마감), 아니면 --start/--end/--last.
- summary: data/key-metrics/*.json 전부로 실험별 평균 · 상한만 모은 요약.md · 요약.csv(엑셀용 UTF-8 BOM)를 만든다.
  openpyxl 이 있으면 요약.xlsx 도 만든다(없으면 건너뛴다). 이 파일들은 생성물이라 손으로 고치지 않는다.
- compare: 기록 파일 여러 개를 지표 × 실험 표로 놓는다. 첫 파일을 기준으로 상한 · 평균의 배율을 붙인다.
- 주소 · 계정은 archive_experiment.py 와 같다(infra/observability/.env, 비밀번호 파일). 비밀번호는 어디에도 쓰지 않는다.
- 표본 = 활동 칸 중 값이 있던 칸 비율. 낮으면 그 지표의 수집 대상이 일부 구간에 없었다(예: 자원 수집 꺼짐 · exporter 누락).
- Grafana 08 장은 고른 시간 범위 전체의 avg · max 다. 시간 범위를 활동 구간에 맞추면 이 도구 값과 거의 같다.
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import archive_experiment as ax  # noqa: E402

if str(ax.DASHGEN) not in sys.path:
    sys.path.insert(0, str(ax.DASHGEN))
from keymetrics import KEY_METRICS, STEP  # noqa: E402

OUT_ROOT = ax.ROOT / 'data' / 'key-metrics'
STEP_S = 15
BETTER = {'up': '↑', 'down': '↓'}


# ── 구간 ────────────────────────────────────────────────────────────────────────────────
ACTIVE_FRACTION = 0.05            # 활동 칸 기준: 그 구간 최대(바닥값 제외)의 5%
ACTIVE_BASIS = ('stored', 'kafka_in')


def window_from_run(path: Path) -> tuple[tuple[float, float], tuple[float, float], dict]:
    """QA-915 런처 run.json → (전체 구간, 발생 구간, 메모용 요약). 전체 = measurement(발생 시작 ~ 소진 마감)."""
    doc = json.loads(path.read_text(encoding='utf-8'))
    m = doc.get('measurement') or {}
    ph = doc.get('phases') or {}
    start = m.get('from') or ph.get('generatorPostedAt')
    end = m.get('to') or ph.get('drainDeadlineAt') or ph.get('generatorEndedAt')
    if not start or not end:
        raise SystemExit(f'{path}: measurement.from/to 도 phases 도 없다. --start/--end 를 준다.')
    gen_start = ph.get('generatorPostedAt') or start
    gen_end = ph.get('generatorEndedAt') or end
    req = doc.get('request') or {}
    info = {'namespace': doc.get('namespace'), 'runId': doc.get('runId'), 'state': doc.get('state'),
            'vehicles': req.get('vehicles'), 'profile': req.get('profile'), 'durationSec': req.get('durationSec')}
    full = (ax.parse_when(start), ax.parse_when(end))
    gen = (ax.parse_when(gen_start), ax.parse_when(gen_end))
    return full, gen, {k: v for k, v in info.items() if v is not None}


def resolve_window(a: argparse.Namespace) -> tuple[tuple[float, float], tuple[float, float], dict]:
    run = {}
    if a.run:
        full, gen, run = window_from_run(Path(a.run))
    else:
        now = time.time()
        end = ax.parse_when(a.end, now) if a.end else now
        start = ax.parse_when(a.start, now) if a.start else end - ax.parse_duration(a.last or '1h')
        full = gen = (start, end)
    if a.skip_warmup:
        w = ax.parse_duration(a.skip_warmup)
        full, gen = (full[0] + w, full[1]), (max(gen[0], full[0] + w), gen[1])
    if full[1] - full[0] < 4 * STEP_S:
        raise SystemExit(f'구간이 너무 짧다({full[1] - full[0]:.0f}s). 최소 {4 * STEP_S}s.')
    return full, gen, run


# ── 계산 ────────────────────────────────────────────────────────────────────────────────
def _scalar(prom: ax.Prom, expr: str, at: float):
    """instant 질의 → 숫자 하나(결과 없음 · NaN 은 None). 계열이 여럿이면 질의 정의가 잘못된 것이라 오류로 둔다."""
    data = prom._post('/api/v1/query', {'query': expr, 'time': repr(at)})
    result = data.get('result', [])
    if not result:
        return None
    if len(result) > 1:
        raise ax.PromError(f'라벨 없는 숫자 하나가 아니다({len(result)}계열): {expr[:120]}')
    return ax._num(result[0]['value'][1])


def _series(prom: ax.Prom, expr: str, start: float, end: float) -> dict[float, float]:
    """15초 격자의 {시각: 값}. 시작을 격자에 맞춰 지표끼리 같은 칸을 본다. NaN · 빈 칸은 뺀다."""
    out = {}
    for s_, e_ in ax.chunks(start, end, STEP_S * ax.RANGE_MAX_POINTS):
        result = prom.query_range(expr, s_, e_, STEP_S)
        if len(result) > 1:
            raise ax.PromError(f'라벨 없는 숫자 하나가 아니다({len(result)}계열): {expr[:120]}')
        for series in result:
            for t, v in series.get('values', []):
                v = ax._num(v)
                if isinstance(v, float) and v == v:
                    out[float(t)] = v
    return out


def active_slots(series: dict[str, dict[float, float]], grid: list[float]) -> set[float]:
    """수신 · 저장 중 하나라도 (값 - 바닥) ≥ 5% × (최대 - 바닥) 인 칸. 저장 지표엔 시스템 로그 INSERT 바닥값이 있다."""
    active = set()
    for key in ACTIVE_BASIS:
        values = series.get(key) or {}
        if not values:
            continue
        lo, hi = min(values.values()), max(values.values())
        if hi - lo <= 0:
            continue
        cut = lo + ACTIVE_FRACTION * (hi - lo)
        active |= {t for t in grid if t in values and values[t] >= cut}
    return active


def measure(prom: ax.Prom, full: tuple[float, float], gen: tuple[float, float], host: str) -> tuple[list[dict], dict]:
    """(지표 행, 활동 칸 정보). 평균 · 상한은 활동 칸에서, 유실 합계는 전체 구간 끝 시각에서."""
    start = -(-int(full[0]) // STEP_S) * STEP_S
    grid = [float(t) for t in range(start, int(full[1]) + 1, STEP_S)]
    series, errors = {}, {}
    for m in KEY_METRICS:
        if m.kind != 'gauge':
            continue
        try:
            series[m.id] = _series(prom, m.q(host), grid[0], grid[-1])
        except ax.PromError as e:
            errors[m.id] = str(e)[:300]
    active = active_slots(series, grid)
    basis = 'pipeline'
    if not active:
        active, basis = {t for t in grid if gen[0] <= t <= gen[1]}, 'generator'
    slots = sorted(active)
    info = {'basis': basis, 'slots': len(slots), 'seconds': len(slots) * STEP_S,
            'from': ax.iso(slots[0]) if slots else None, 'to': ax.iso(slots[-1]) if slots else None,
            'windowSlots': len(grid)}
    full_rng = f'{int(round(full[1] - full[0]))}s'
    rows = []
    for m in KEY_METRICS:
        row = {'n': m.n, 'id': m.id, 'group': m.group, 'part': m.part, 'title': m.title, 'unit': m.unit_text,
               'better': m.better, 'kind': m.kind}
        if m.id in errors:
            row['error'] = errors[m.id]
        elif m.kind == 'total':
            try:
                row['total'] = _scalar(prom, m.total(host, full_rng), full[1])
            except ax.PromError as e:
                row['error'] = str(e)[:300]
        else:
            vals = [series[m.id][t] for t in slots if t in series[m.id]]
            row['avg'] = sum(vals) / len(vals) if vals else None
            row['max'] = max(vals) if vals else None
            row['coverage'] = round(len(vals) / len(slots), 3) if slots else None
        rows.append(row)
    return rows, info


# ── 표시 ────────────────────────────────────────────────────────────────────────────────
def fmt(value, unit: str) -> str:
    if value is None:
        return '—'
    if unit == 'MiB':
        value = value / (1024 * 1024)
    if unit == '초':
        return f'{value:.3f}'
    if unit in ('%', '코어'):
        return f'{value:.2f}'
    return f'{value:,.0f}' if abs(value) >= 100 else f'{value:,.1f}'


def cell(row: dict) -> tuple[str, str]:
    """(평균 칸, 상한 칸). 유실은 합계 하나라 평균 칸에 쓰고 상한은 비운다."""
    if row.get('error'):
        return '오류', '오류'
    if row['kind'] == 'total':
        return fmt(row.get('total'), row['unit']) + ' (합계)', '—'
    return fmt(row.get('avg'), row['unit']), fmt(row.get('max'), row['unit'])


def record_table(doc: dict) -> str:
    lines = [window_line(doc), '',
             '| # | 묶음 | 구간 | 지표 | 단위 | 평균 | 상한 | 표본 |', '|---:|---|---|---|---|---:|---:|---:|']
    for r in doc['metrics']:
        avg, mx = cell(r)
        cov = r.get('coverage')
        cov_text = '—' if r['kind'] == 'total' else ('없음' if cov is None else f'{cov * 100:.0f}%')
        lines.append(f"| {r['n']} | {r['group']} | {r['part']} | {r['title']} {BETTER[r['better']]} | {r['unit']} | {avg} | {mx} | {cov_text} |")
    lines.append('')
    lines.append('↑ 클수록 좋음 · ↓ 작을수록 좋음. 유실은 구간 합계. 최종 유실 · 중복 판정은 QA-915 verify.')
    return '\n'.join(lines)


def window_line(doc: dict) -> str:
    w, act = doc['window'], doc.get('active') or {}
    basis = {'pipeline': '수신 · 저장이 있던 칸', 'generator': '서버 지표 없음 → 발생 구간 칸'}.get(act.get('basis'), '')
    return (f"**{doc['label']}** · 구간 {w['start']} ~ {w['end']} ({w['seconds']:.0f}초) · "
            f"활동 {act.get('seconds', 0):.0f}초({basis}) · host {doc['host']}")


def ratio(base, other) -> str:
    if base in (None, 0) or other is None:
        return ''
    return f' (×{other / base:.2f})'


def compare_table(docs: list[dict]) -> str:
    head = '| # | 지표 | 단위 | ' + ' | '.join(f"{d['label']} 평균 / 상한" for d in docs) + ' |'
    lines = [head, '|---:|---|---|' + '---:|' * len(docs)]
    by_doc = [{r['id']: r for r in d['metrics']} for d in docs]
    for r0 in docs[0]['metrics']:
        cells = []
        for i, rows in enumerate(by_doc):
            r = rows.get(r0['id'])
            if r is None:
                cells.append('—')
                continue
            avg, mx = cell(r)
            if i and not r.get('error'):
                base = by_doc[0].get(r0['id'], {})
                if r['kind'] == 'total':
                    avg += ratio(base.get('total'), r.get('total'))
                else:
                    avg += ratio(base.get('avg'), r.get('avg'))
                    mx += ratio(base.get('max'), r.get('max'))
            cells.append(avg if r['kind'] == 'total' else f'{avg} / {mx}')
        lines.append(f"| {r0['n']} | {r0['title']} {BETTER[r0['better']]} | {r0['unit']} | " + ' | '.join(cells) + ' |')
    lines.append('')
    lines.append(f"배율 = 각 실험 ÷ 첫 실험({docs[0]['label']}). ↑ 지표는 배율이 클수록, ↓ 지표는 작을수록 좋다.")
    return '\n'.join(lines)


# ── 요약 파일 ───────────────────────────────────────────────────────────────────────────
def load_records(root: Path = OUT_ROOT) -> list[dict]:
    docs = []
    for p in sorted(root.glob('*.json')):
        try:
            d = json.loads(p.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            continue
        if d.get('tool') == 'key_metrics':
            docs.append(d)
    return sorted(docs, key=lambda d: d['window']['start'])


def _scale(value, unit):
    if value is None:
        return None
    return value / (1024 * 1024) if unit == 'MiB' else value


def summary_md(docs: list[dict]) -> str:
    out = ['# 실험별 핵심 지표 10 — 평균 · 상한', '',
           '> 자동 생성: `python bench/obs/key_metrics.py summary`(record 할 때마다 다시 만든다). 손으로 고치지 않는다. '
           '지표 정의는 `infra/observability/grafana/dashgen/keymetrics.py` · Grafana 08 장과 같다. '
           '평균 · 상한은 활동 칸(수신 · 저장이 있던 15초 칸), 유실은 소진 마감까지의 합계다. '
           '↑ 클수록 좋음 · ↓ 작을수록 좋음. — 는 그 구간에 지표가 없던 것.',
           '', '## 실험 목록 (최근 순)', '', '| 실험 | 구간(UTC) | 활동 초 | 대수 | 메모 |', '|---|---|---:|---:|---|']
    for d in reversed(docs):
        run = d.get('run') or {}
        w = d['window']
        note = (d.get('note') or '').replace('|', '/')
        act = (d.get('active') or {}).get('seconds', 0)
        out.append(f"| {d['label']} | {w['start']} ~ {w['end'][11:]} | {act:.0f} | {run.get('vehicles', '—')} | {note} |")
    for d in reversed(docs):
        out += ['', f"## {d['label']}", '', window_line(d), '', '| # | 지표 | 단위 | 평균 | 상한 |', '|---:|---|---|---:|---:|']
        for r in d['metrics']:
            avg, mx = cell(r)
            out.append(f"| {r['n']} | {r['title']} {BETTER[r['better']]} | {r['unit']} | {avg} | {mx} |")
    return '\n'.join(out) + '\n'


def summary_rows(docs: list[dict]) -> tuple[list[str], list[list]]:
    """엑셀용 넓은 표: 실험 한 줄 = 지표마다 평균 · 상한 두 칸(유실은 합계 한 칸)."""
    head = ['실험', '구간 시작(UTC)', '구간 끝(UTC)', '활동 초', '대수', '메모']
    for m in KEY_METRICS:
        name = f'{m.n}. {m.title} ({m.unit_text})'
        head += [f'{name} 합계'] if m.kind == 'total' else [f'{name} 평균', f'{name} 상한']
    rows = []
    for d in docs:
        run = d.get('run') or {}
        w = d['window']
        row = [d['label'], w['start'], w['end'], (d.get('active') or {}).get('seconds'), run.get('vehicles'), d.get('note') or '']
        by = {r['id']: r for r in d['metrics']}
        for m in KEY_METRICS:
            r = by.get(m.id, {})
            if m.kind == 'total':
                row.append(_scale(r.get('total'), m.unit_text))
            else:
                row += [_scale(r.get('avg'), m.unit_text), _scale(r.get('max'), m.unit_text)]
        rows.append([round(v, 4) if isinstance(v, float) else v for v in row])
    return head, rows


def write_summary(root: Path = OUT_ROOT, log=print) -> list[Path]:
    docs = load_records(root)
    root.mkdir(parents=True, exist_ok=True)
    md = root / '요약.md'
    md.write_text(summary_md(docs), encoding='utf-8', newline='\n')
    written = [md]
    head, rows = summary_rows(docs)
    path = root / '요약.csv'
    with path.open('w', encoding='utf-8-sig', newline='') as f:
        w = csv.writer(f)
        w.writerow(head)
        w.writerows(rows)
    written.append(path)
    try:
        import openpyxl  # 선택. 없으면 csv 를 엑셀로 연다
        from openpyxl.styles import Font
    except ImportError:
        openpyxl = None
    if openpyxl is not None:
        wb = openpyxl.Workbook()
        ws = wb.active
        ws.title = '실험별 평균·상한'
        ws.append(head)
        for row in rows:
            ws.append(row)
        for c in ws[1]:
            c.font = Font(bold=True)
        ws.freeze_panes = 'B2'
        ws2 = wb.create_sheet('지표 설명')
        ws2.append(['#', '묶음', '구간', '지표', '단위', '좋은 방향', '무엇', '주의'])
        for m in KEY_METRICS:
            ws2.append([m.n, m.group, m.part, m.title, m.unit_text, '클수록' if m.better == 'up' else '작을수록', m.what, m.note])
        path = root / '요약.xlsx'
        try:
            wb.save(path)
            written.append(path)
        except PermissionError:
            log(f'{path.name} 이 열려 있어 건너뛴다(엑셀을 닫고 summary 를 다시 실행).')
    log('summary: ' + ', '.join(p.name for p in written) + f' ({len(docs)}개 실험, {root})')
    return written


# ── 명령 ────────────────────────────────────────────────────────────────────────────────
def run_record(a: argparse.Namespace, log=print) -> int:
    full, gen, run = resolve_window(a)
    conn = ax.resolve_connection(a)
    prom = ax.Prom(conn['prometheus'], conn['user'], conn['password'], timeout=a.timeout)
    host = 'host=~"' + a.host.replace('"', '\\"') + '"'
    metrics, active = measure(prom, full, gen, host)

    def win(w):
        return {'start': ax.iso(w[0]), 'end': ax.iso(w[1]), 'seconds': w[1] - w[0], 'step': STEP}

    doc = {'tool': 'key_metrics', 'version': 3, 'label': a.label, 'note': a.note, 'run': run or None,
           'window': win(full), 'generator': win(gen), 'active': active,
           'host': a.host, 'prometheus': conn['prometheus'], 'recordedAt': ax.iso(time.time()), 'metrics': metrics}
    out = ax.ensure_under_data(Path(a.out) if a.out else OUT_ROOT / f'{ax.safe_name(a.label)}_{ax.stamp(full[0])}.json')
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(doc, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    log(record_table(doc))
    log(f'\nsaved: {out.relative_to(ax.ROOT)}')
    if not a.out:
        write_summary(log=log)
    errors = [r['id'] for r in metrics if r.get('error')]
    if errors:
        print(f'질의 오류: {", ".join(errors)}', file=sys.stderr)
        return 1
    return 0


def run_compare(a: argparse.Namespace, log=print) -> int:
    docs = [json.loads(Path(p).read_text(encoding='utf-8')) for p in a.files]
    if len(docs) < 2:
        raise SystemExit('비교할 기록 파일을 두 개 이상 준다.')
    log(compare_table(docs))
    return 0


def run_summary(a: argparse.Namespace, log=print) -> int:
    write_summary(ax.ensure_under_data(Path(a.root)), log=log)
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest='cmd', required=True)
    r = sub.add_parser('record', help='한 실험 구간의 평균 · 상한을 기록')
    r.add_argument('--run', help='QA-915 런처 run.json(measurement 구간을 쓴다)')
    r.add_argument('--start', help='ISO 8601 UTC · now-30m · -30m')
    r.add_argument('--end', help='기본 now')
    r.add_argument('--last', help='--start 없이 끝에서 거슬러 가는 길이(예 30m). 기본 1h')
    r.add_argument('--skip-warmup', help='구간 시작에서 이만큼 뺀다(예 2m). 워밍업을 평균에서 제외')
    r.add_argument('--label', required=True, help='실험 이름(파일 이름 · 비교표 열 제목)')
    r.add_argument('--note', help='구현 · 설정 · 대수 등 메모')
    r.add_argument('--host', default='.*', help='host 라벨 정규식(기본 전체)')
    r.add_argument('--out', help=f'기본 {OUT_ROOT.relative_to(ax.ROOT)}/<label>_<시작 시각>.json(기본 경로일 때만 요약 파일도 갱신)')
    r.add_argument('--env-file', default=str(ax.ROOT / 'infra' / 'observability' / '.env'))
    r.add_argument('--prometheus')
    r.add_argument('--grafana')
    r.add_argument('--prom-user')
    r.add_argument('--prom-password-file')
    r.add_argument('--prom-password', help='가능하면 파일을 쓴다(명령 이력에 남지 않게)')
    r.add_argument('--timeout', type=float, default=120)
    r.set_defaults(func=run_record)
    c = sub.add_parser('compare', help='기록 파일 여러 개를 나란히')
    c.add_argument('files', nargs='+')
    c.set_defaults(func=run_compare)
    sm = sub.add_parser('summary', help='기록 전부로 요약.md · 요약.csv(· 요약.xlsx) 다시 만들기')
    sm.add_argument('--root', default=str(OUT_ROOT))
    sm.set_defaults(func=run_summary)
    return p


def main(argv: list[str] | None = None) -> int:
    a = build_parser().parse_args(argv)
    return a.func(a)


if __name__ == '__main__':
    sys.exit(main())
