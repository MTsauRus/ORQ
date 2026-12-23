"""BUF-306 A/B 요약 — kafka_path_ab.sh 결과 폴더(실행 N개)를 실행별 표와 저장 방식별 평균 · 범위로 정리한다.

    python bench/queue/kafka_path_ab_summary.py bench/results/buf306/ab/L1 [bench/results/buf306/ab/L2 …]

실행 폴더마다 읽는 것: run.json(조건) · mount.txt(실제 mount) · load/summary.json · load/timeline.csv(초별 응답) ·
metrics.csv(프로듀서 지연 · 동시 처리 수) · observe.csv(lag) · stats.csv(CPU) · verify.json(누락 · 중복).

부하 구간 = metrics.csv에서 수신 요청 수가 처음 잡힌 표본부터 DURATION초. 프로듀서 지연 · 동시 처리 수 · CPU는 이 구간만,
응답 코드 · 지연은 load.py가 센 전체(대기 줄을 다 보낸 drain 포함), 수락 줄/초는 load.py timeline의 생성 구간 합 ÷ DURATION.
출력: 각 레벨 폴더에 summary.md(표) · summary.json(값 + 그래프용 초별 계열).
"""

from __future__ import annotations

import csv
import json
import math
import pathlib
import statistics
import sys

SATURATION = 32   # 결정 0010 수신 동시 요청 상한(OHT_INGEST_MAX_CONCURRENT_REQUESTS 기본값)


def fnum(v: str | None) -> float | None:
    if v in (None, ''):
        return None
    try:
        x = float(v)
    except ValueError:
        return None
    return None if math.isnan(x) else x


def pct(values: list[float], q: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    return s[min(len(s) - 1, int(q * len(s)))]


def read_csv(path: pathlib.Path) -> list[dict]:
    if not path.exists():
        return []
    with open(path, encoding='utf-8', newline='') as f:
        return list(csv.DictReader(f))


def cpu(v: str) -> float | None:
    return fnum(v.strip().rstrip('%')) if v else None


def summarize_run(d: pathlib.Path) -> dict | None:
    run_json = d / 'run.json'
    load_json = d / 'load' / 'summary.json'
    if not run_json.exists() or not load_json.exists():
        return None
    run = json.loads(run_json.read_text(encoding='utf-8'))
    load = json.loads(load_json.read_text(encoding='utf-8'))
    verify = json.loads((d / 'verify.json').read_text(encoding='utf-8')) if (d / 'verify.json').exists() else {}
    duration = int(run['duration'])

    codes = {int(k): v for k, v in load['requests_by_status'].items()}
    requests = sum(codes.values())
    timeline = read_csv(d / 'load' / 'timeline.csv')
    gen = [r for r in timeline if int(r['t']) < duration]
    accepted_gen = sum(int(r['accepted_lines']) for r in gen)

    metrics = read_csv(d / 'metrics.csv')
    req_cols = ('requests_accepted', 'requests_rejected_busy', 'requests_kafka_unavailable', 'requests_other')
    start = next((float(r['t']) for r in metrics if any(fnum(r.get(c)) for c in req_cols)), None)
    window = [r for r in metrics if start is not None and start <= float(r['t']) < start + duration]
    lat_avg = [x for x in (fnum(r['producer_latency_avg_ms']) for r in window) if x is not None]
    lat_max = [x for x in (fnum(r['producer_latency_max_ms']) for r in window) if x is not None]
    inflight = [x for x in (fnum(r['inflight_requests']) for r in window) if x is not None]

    observe = read_csv(d / 'observe.csv')
    lags = [x for x in (fnum(r.get('lag')) for r in observe) if x is not None]
    oldest = [x for x in (fnum(r.get('oldest_s')) for r in observe) if x is not None]

    stats = read_csv(d / 'stats.csv')
    cpu_by = {}
    for r in stats:
        t = fnum(r.get('t'))
        if t is None or start is None or not (start <= t < start + duration):
            continue
        name = r['name'].rsplit('-', 2)[-2] if r['name'].count('-') >= 2 else r['name']
        c = cpu(r.get('cpu', ''))
        if c is not None:
            cpu_by.setdefault(name, []).append(c)

    def r1(x):
        return None if x is None else round(x, 1)

    series = []
    for r in window:
        series.append({'t': round(float(r['t']) - start, 1),
                       'lat_avg': fnum(r['producer_latency_avg_ms']), 'inflight': fnum(r['inflight_requests'])})
    per_sec = [{'t': int(r['t']), 'accepted': int(r['accepted_lines']), 's503': int(r['s503']),
                'p50': fnum(r['latency_p50_ms'])} for r in gen]
    return {
        'run': run['run'], 'mode': run['mode'], 'mount': (d / 'mount.txt').read_text(encoding='utf-8').strip()
        if (d / 'mount.txt').exists() else run.get('mount'),
        'target_lps': load['target_lines_per_second'], 'duration_s': duration,
        'accepted_lps': round(accepted_gen / duration),
        'accepted_ratio': round(accepted_gen / max(1, load['target_lines_per_second'] * duration), 4),
        'requests': requests, 's503': codes.get(503, 0), 's503_ratio': round(codes.get(503, 0) / max(1, requests), 4),
        'other_non200': sum(v for k, v in codes.items() if k not in (200, 503)),
        'resp_p50_ms': load['latency_ms']['p50'], 'resp_p95_ms': load['latency_ms']['p95'],
        'resp_mean_ms': load['latency_ms']['mean'],
        'prod_lat_avg_ms': r1(statistics.fmean(lat_avg)) if lat_avg else None,
        'prod_lat_avg_p95_ms': r1(pct(lat_avg, 0.95)), 'prod_lat_max_ms': r1(max(lat_max)) if lat_max else None,
        'inflight_p50': r1(pct(inflight, 0.5)), 'inflight_p95': r1(pct(inflight, 0.95)),
        'inflight_max': r1(max(inflight)) if inflight else None,
        'inflight_saturated_ratio': round(sum(1 for x in inflight if x >= SATURATION) / len(inflight), 3) if inflight else None,
        'lag_max': int(max(lags)) if lags else None, 'oldest_max_s': r1(max(oldest)) if oldest else None,
        'drain_s': load['drain_seconds'], 'pending_end': load['pending_lines_at_end'],
        'cpu_mean': {k: r1(statistics.fmean(v)) for k, v in sorted(cpu_by.items())},
        'missing': verify.get('missing'), 'logical_duplicates': verify.get('logical_duplicates'),
        'samples': len(window), 'series': series, 'per_sec': per_sec,
    }


KEYS = [('accepted_lps', '수락 줄/s'), ('s503_ratio', '503 비율'), ('resp_p50_ms', '응답 p50 ms'),
        ('resp_p95_ms', '응답 p95 ms'), ('prod_lat_avg_ms', '프로듀서 지연 avg ms'), ('prod_lat_max_ms', '프로듀서 지연 max ms'),
        ('inflight_p95', '동시 처리 p95'), ('inflight_max', '동시 처리 max'),
        ('inflight_saturated_ratio', f'동시 처리 ≥{SATURATION} 비율'), ('lag_max', 'lag max'), ('drain_s', 'drain s')]


def fmt(v, key: str = '') -> str:
    if v is None:
        return '—'
    if key.endswith('ratio'):
        return f'{v * 100:.2f}%'
    if isinstance(v, float):
        return f'{v:,.1f}'
    if isinstance(v, int):
        return f'{v:,}'
    return str(v)


def by_mode(runs: list[dict]) -> dict:
    out = {}
    for mode in ('bind', 'volume'):
        rs = [r for r in runs if r['mode'] == mode]
        if not rs:
            continue
        agg = {'n': len(rs)}
        for k, _ in KEYS:
            vals = [r[k] for r in rs if r[k] is not None]
            if vals:
                agg[k] = {'mean': round(statistics.fmean(vals), 4), 'min': min(vals), 'max': max(vals)}
        out[mode] = agg
    return out


def ratio_line(agg: dict, key: str) -> str:
    b, v = agg.get('bind', {}).get(key), agg.get('volume', {}).get(key)
    if not b or not v or not v['mean']:
        return '—'
    return f"{b['mean'] / v['mean']:.2f}×"


def write_level(level_dir: pathlib.Path) -> dict:
    runs = [r for r in (summarize_run(d) for d in sorted(level_dir.iterdir()) if d.is_dir()) if r]
    agg = by_mode(runs)
    env = (level_dir / 'env.txt').read_text(encoding='utf-8') if (level_dir / 'env.txt').exists() else ''
    lines = [f'# BUF-306 A/B {level_dir.name}', '', '```', env.strip(), '```', '',
             '## 실행별', '',
             '| 실행 | mount | 수락 줄/s (목표) | 요청 | 503 | 503 비율 | 응답 p50 / p95 ms | 프로듀서 지연 avg / max ms '
             '| 동시 처리 p50 / p95 / max | ≥32 비율 | lag max | drain s | CPU kafka / backend % | 누락 · 논리 중복 |',
             '|---|---|---|---|---|---|---|---|---|---|---|---|---|---|']
    for r in runs:
        c = r['cpu_mean']
        lines.append(
            f"| {r['run']} | {r['mount'].split(' ')[0]} | {r['accepted_lps']:,} ({r['target_lps']:,}) | {r['requests']:,} "
            f"| {r['s503']:,} | {fmt(r['s503_ratio'], 'ratio')} | {fmt(r['resp_p50_ms'])} / {fmt(r['resp_p95_ms'])} "
            f"| {fmt(r['prod_lat_avg_ms'])} / {fmt(r['prod_lat_max_ms'])} "
            f"| {fmt(r['inflight_p50'])} / {fmt(r['inflight_p95'])} / {fmt(r['inflight_max'])} "
            f"| {fmt(r['inflight_saturated_ratio'], 'ratio')} | {fmt(r['lag_max'])} | {fmt(r['drain_s'])} "
            f"| {fmt(c.get('kafka'))} / {fmt(c.get('backend'))} | {r['missing']} · {r['logical_duplicates']} |")
    lines += ['', '## 저장 방식별 평균 (최소 ~ 최대)', '', '| 지표 | bind | volume | bind ÷ volume |', '|---|---|---|---|']
    for k, label in KEYS:
        cells = []
        for mode in ('bind', 'volume'):
            a = agg.get(mode, {}).get(k)
            cells.append('—' if not a else f"{fmt(a['mean'], k)} ({fmt(a['min'], k)} ~ {fmt(a['max'], k)})")
        lines.append(f'| {label} | {cells[0]} | {cells[1]} | {ratio_line(agg, k)} |')
    (level_dir / 'summary.md').write_text('\n'.join(lines) + '\n', encoding='utf-8')
    result = {'level': level_dir.name, 'env': env, 'runs': runs, 'by_mode': agg}
    (level_dir / 'summary.json').write_text(json.dumps(result, ensure_ascii=False, indent=1), encoding='utf-8')
    print('\n'.join(lines))
    return result


def main() -> int:
    if len(sys.argv) < 2:
        print(__doc__)
        return 2
    for p in sys.argv[1:]:
        write_level(pathlib.Path(p))
    return 0


if __name__ == '__main__':
    sys.exit(main())
