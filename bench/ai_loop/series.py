#!/usr/bin/env python3
"""CHORE-1114 · 보관본(data/obs-archive/<실험>/samples/*.jsonl.gz)의 원시 표본을 그룹별 통계로 줄인다. 표준 라이브러리만 쓴다.

왜: 실험 한 번의 보관본은 지표 600여 종 · 표본 수백만 개라 AI 가 통째로 읽을 수 없다. 이 모듈이 "지표 하나 + 묶는 라벨"을
    평균 · 최대 · p95 몇 줄로 줄여 준다. 증거 묶음(evidence.py)의 기본 드릴다운과, AI 가 분석 중에 직접 부르는
    `loop.py series` 가 같은 함수를 쓴다. 보고서 검증(claims.py)도 같은 함수로 AI 가 인용한 숫자를 다시 계산한다.

- 한 줄 = 계열 하나 {"metric","labels","t":[초],"v":[값]} (archive_experiment.py 가 남긴 형식).
- 15초 칸에 맞춘 뒤, 같은 그룹의 계열을 칸마다 합치고(sum · max · avg · count), 칸들의 평균 · 최대 · p95 · 마지막을 낸다.
- rate=True 면 누적 카운터를 초당 증가량으로 바꾼다(값이 줄면 재시작으로 보고 그 칸은 새 값에서 다시 센다).
- 묶는 라벨은 SAFE_LABELS 만 허용한다. 장비 번호 · 컨테이너 id · 경로처럼 원문 흔적이 섞일 수 있는 라벨 값은 출력하지 않는다.
- 컨테이너 지표(라벨 id)는 oht_container_info 로 compose_service · compose_project · service 를 붙여 준다(어느 PC 의 어떤 서비스인지).
  service 는 끝 번호를 뗀 이름이다(agent-0001 … agent-2401 → agent, store-2 → store). 같은 일을 하는 컨테이너를 한 줄로 합칠 때 쓴다.
"""
from __future__ import annotations

import gzip
import json
import math
import re
from pathlib import Path

STEP = 15
SAFE_LABELS = frozenset({
    'host', 'job', 'role', 'mode', 'status', 'upstream_status', 'route', 'result', 'reason', 'stage', 'phase', 'limit',
    'topic', 'consumergroup', 'state', 'compose_service', 'compose_project', 'service', 'profile'})
COMBINE = ('sum', 'max', 'avg', 'count')
STATS = ('avg', 'max', 'p95', 'min', 'last')
_NAME_RE = re.compile(r'^[A-Za-z_:][A-Za-z0-9_:]*$')
_TAIL_NUMBER_RE = re.compile(r'[-_]\d+$')
CONTAINER_LABELS = frozenset({'compose_service', 'compose_project', 'service'})


def service_group(compose_service: str) -> str:
    """agent-0001 → agent · store-2 → store · ingest-1 → ingest. 번호가 없으면 그대로."""
    return _TAIL_NUMBER_RE.sub('', compose_service)


class SeriesError(ValueError):
    """잘못된 질의(없는 지표 · 허용하지 않는 라벨). 메시지를 그대로 사용자 · AI 에게 보여 준다."""


def metric_path(archive: Path, metric: str) -> Path:
    if not _NAME_RE.match(metric):
        raise SeriesError(f'지표 이름이 아니다: {metric!r}')
    return Path(archive) / 'samples' / f'{metric}.jsonl.gz'


def load_series(archive: Path, metric: str) -> list[dict]:
    path = metric_path(archive, metric)
    if not path.exists():
        raise SeriesError(f'이 보관본에 없는 지표: {metric} (목록은 {Path(archive).name}/series_index.json)')
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        return [json.loads(line) for line in f if line.strip()]


def container_names(archive: Path) -> dict[tuple[str, str], dict[str, str]]:
    """(host, id) → {'compose_service', 'compose_project', 'service'}. 지표가 없으면 빈 dict."""
    try:
        rows = load_series(archive, 'oht_container_info')
    except SeriesError:
        return {}
    out = {}
    for r in rows:
        lab = r.get('labels', {})
        out[(lab.get('host', ''), lab.get('id', ''))] = {
            'compose_service': lab.get('compose_service', ''), 'compose_project': lab.get('compose_project', ''),
            'service': service_group(lab.get('compose_service', ''))}
    return out


def _matches(labels: dict, where: dict | None) -> bool:
    """where = {라벨: 정규식}. 값이 '!' 로 시작하면 "일치하지 않는 것". 전체 일치(fullmatch)로 본다."""
    for key, pattern in (where or {}).items():
        negate = pattern.startswith('!')
        hit = re.fullmatch(pattern[1:] if negate else pattern, str(labels.get(key, ''))) is not None
        if hit == negate:
            return False
    return True


def _bucket(t: float) -> int:
    return int(round(t / STEP)) * STEP


def _points(series: dict, rate: bool, window: tuple[float, float] | None) -> dict[int, float]:
    """계열 하나 → {칸 시각: 값}. 한 칸에 표본이 여럿이면 마지막 값."""
    ts, vs = series.get('t', []), series.get('v', [])
    out: dict[int, float] = {}
    prev_t = prev_v = None
    for t, v in zip(ts, vs):
        if not isinstance(v, (int, float)) or v != v:
            continue
        value = None
        if rate:
            if prev_t is not None and t > prev_t:
                dv = v - prev_v
                value = (v if dv < 0 else dv) / (t - prev_t)
            prev_t, prev_v = t, v
        else:
            value = float(v)
        if value is None or (window and not (window[0] <= t <= window[1])):
            continue
        out[_bucket(t)] = value
    return out


def _stats(values: list[float]) -> dict:
    ordered = sorted(values)
    p95 = ordered[min(len(ordered) - 1, max(0, math.ceil(0.95 * len(ordered)) - 1))]
    return {'avg': sum(values) / len(values), 'max': ordered[-1], 'p95': p95, 'min': ordered[0], 'n': len(values)}


def sig(value: float | None, digits: int = 6) -> float | None:
    """유효 숫자 digits 자리로 줄인다(증거 묶음을 작게, 비교는 claims.py 의 허용 오차가 맡는다)."""
    if value is None or value == 0 or value != value:
        return value
    return round(value, digits - 1 - int(math.floor(math.log10(abs(value)))))


def _check_by(by: list[str]) -> None:
    bad = [b for b in by if b not in SAFE_LABELS]
    if bad:
        raise SeriesError(f'묶을 수 없는 라벨: {", ".join(bad)}. 허용: {", ".join(sorted(SAFE_LABELS))}')


def _grouped(archive: Path, metric: str, by: list[str], rate: bool, where: dict | None,
             window: tuple[float, float] | None, combine: str) -> dict[str, dict]:
    """그룹 키 → {'group': {라벨: 값}, 'series': 계열 수, 'points': {칸: 합친 값}}."""
    if combine not in COMBINE:
        raise SeriesError(f'combine 은 {COMBINE} 중 하나')
    _check_by(by)
    names = None
    groups: dict[str, dict] = {}
    for s in load_series(archive, metric):
        labels = dict(s.get('labels', {}))
        if CONTAINER_LABELS & (set(by) | set(where or {})):
            if 'compose_service' in labels:
                labels['service'] = service_group(labels['compose_service'])
            elif 'id' in labels:
                names = container_names(archive) if names is None else names
                labels.update(names.get((labels.get('host', ''), labels['id']), {}))
        if not _matches(labels, where):
            continue
        pts = _points(s, rate, window)
        if not pts:
            continue
        key = '|'.join(str(labels.get(b, '')) for b in by) or 'all'
        g = groups.setdefault(key, {'group': {b: str(labels.get(b, '')) for b in by}, 'series': 0, 'cells': {}})
        g['series'] += 1
        for t, v in pts.items():
            g['cells'].setdefault(t, []).append(v)
    for g in groups.values():
        cells = g.pop('cells')
        fn = {'sum': sum, 'max': max, 'avg': lambda xs: sum(xs) / len(xs), 'count': len}[combine]
        g['points'] = {t: float(fn(xs)) for t, xs in sorted(cells.items())}
    return groups


def group_stats(archive: Path, spec: dict, window: tuple[float, float] | None = None) -> list[dict]:
    """spec → 그룹별 통계 행. spec 은 드릴다운 정의이자 보고서의 근거 숫자를 다시 계산하는 열쇠다.

    spec 키: metric(필수) · rate(bool) · by([라벨]) · where({라벨: 정규식}) · combine(sum|max|avg|count) · scale(곱할 값)
             · per(분모 지표 — 주면 rate(metric) ÷ rate(per) 를 칸마다 계산. 예: _sum ÷ _count = 평균)
    """
    by = list(spec.get('by') or [])
    where = spec.get('where') or None
    combine = spec.get('combine', 'sum')
    scale = float(spec.get('scale', 1.0))
    num = _grouped(Path(archive), spec['metric'], by, bool(spec.get('rate')), where, window, combine)
    den = _grouped(Path(archive), spec['per'], by, True, where, window, combine) if spec.get('per') else None
    rows = []
    for key in sorted(num):
        g = num[key]
        points = g['points']
        if den is not None:
            d = den.get(key, {}).get('points', {})
            points = {t: v / d[t] for t, v in points.items() if d.get(t, 0) > 0}
        if not points:
            continue
        values = [v * scale for v in points.values()]
        st = _stats(values)
        row = {'key': key, 'group': g['group'], 'series': g['series'], 'n': st['n'], 'last': sig(values[-1])}
        row.update({k: sig(st[k]) for k in ('avg', 'max', 'p95', 'min')})
        rows.append(row)
    return rows


def label_summary(archive: Path, metric: str) -> dict:
    """지표의 라벨 키와, 허용 라벨의 값 목록(최대 30개). 그 밖의 라벨은 서로 다른 값의 수만 알려 준다."""
    rows = load_series(archive, metric)
    seen: dict[str, set] = {}
    for r in rows:
        for k, v in r.get('labels', {}).items():
            seen.setdefault(k, set()).add(str(v))
    labels = {}
    for k in sorted(seen):
        labels[k] = sorted(seen[k])[:30] if k in SAFE_LABELS else f'(값 {len(seen[k])}종 · 출력하지 않음)'
    return {'metric': metric, 'series': len(rows), 'labels': labels}
