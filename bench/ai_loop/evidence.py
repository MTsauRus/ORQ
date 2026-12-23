#!/usr/bin/env python3
"""CHORE-1114 · ④ 증거 묶음 — 보관본 · 핵심 지표 10 · 실제 구성 · 직전 회차를 AI 가 읽을 수 있는 JSON 하나로 줄인다. 표준 라이브러리만 쓴다.

왜: 실험 한 번은 지표 600여 종 · 표본 수백만 개다. AI 에 통째로 주면 읽지도 못하고, 숫자를 지어내도 확인할 길이 없다.
    그래서 **숫자는 전부 코드가 계산**해 이 파일 하나에 담고, AI 는 이 파일의 값을 '경로'로 인용한다(claims.py 가 대조).

evidence.json 의 구성(경로는 '/' 로 잇는다. 예: key/stored/avg · drill/service_cpu/dist-d|clickhouse/max):
  round · baseline    이번 회차 · 비교 회차의 이름 · 구간 · 활동 구간
  key · baseline_key  핵심 지표 10(bench/obs/key_metrics.py 기록)의 평균 · 상한 · 합계
  verdict             지표별 개선 · 악화 · 동일(허용 폭 ±5%) + 안전 조건(유실 0 등) + 비교 가능성
  stages · stage_order · signals   구간 신호등(8구간)과 주의 · 위험에 닿은 신호(임계값 · 뜻 · 조치 문구 포함)
  drill · baseline_drill           PC · 서비스 · 구간별 기본 드릴다운(DRILLS) — 병목을 가르는 자원 · 처리량 · 대기
  snapshot · snapshot_diff         실제 구성(snapshot.py)과 직전 회차 대비 달라진 것
  prev                직전 회차 제안서의 예상 수치를 이번 결과로 채점한 것(자기 채점)
  catalog             보관본에 있는 지표 이름 수(더 파고들 때는 `loop.py series`)
"""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import series as sx
import snapshot as snap_mod

TOLERANCE_PCT = 5.0          # 이 폭 안의 변화는 '동일'(실험 간 잡음). 초기값 — 같은 조건 반복 실험으로 좁힌다
REJECT_WARN_PCT = 1.0        # 수집 거절 · 오류율 평균이 이 값 이상이면 안전 조건 '주의'. 초기값
DRILL_TOP = 25               # 드릴다운 하나에서 남기는 그룹 수(최대값 큰 순)
STATE_RANK = {'미배치': -1, '정상': 0, '주의': 1, '위험': 2}

# 기본 드릴다운 — 병목을 가를 때 사람이 대시보드에서 늘 보던 것들. spec 은 series.group_stats 가 읽는다.
DRILLS = [
    {'name': 'host_cpu_busy', 'stage': 'host', 'title': 'PC별 CPU 사용', 'unit': '코어',
     'spec': {'metric': 'node_cpu_seconds_total', 'rate': True, 'by': ['host'], 'where': {'mode': '!idle|iowait'}}},
    {'name': 'host_cpu_cores', 'stage': 'host', 'title': 'PC별 논리 코어 수', 'unit': '개',
     'spec': {'metric': 'node_cpu_seconds_total', 'by': ['host'], 'where': {'mode': 'idle'}, 'combine': 'count'}},
    {'name': 'host_cpu_wait', 'stage': 'host', 'title': 'PC별 CPU 대기 압력(1 = 항상 누군가 CPU 를 기다림)', 'unit': '비율',
     'spec': {'metric': 'node_pressure_cpu_waiting_seconds_total', 'rate': True, 'by': ['host']}},
    {'name': 'host_mem_available', 'stage': 'host', 'title': 'PC별 남은 메모리', 'unit': 'GiB',
     'spec': {'metric': 'node_memory_MemAvailable_bytes', 'by': ['host'], 'scale': 1 / 2 ** 30}},
    {'name': 'host_net_rx', 'stage': 'host', 'title': 'PC별 수신', 'unit': 'Mbit/s',
     'spec': {'metric': 'node_network_receive_bytes_total', 'rate': True, 'by': ['host'], 'scale': 8 / 1e6}},
    {'name': 'host_net_tx', 'stage': 'host', 'title': 'PC별 송신', 'unit': 'Mbit/s',
     'spec': {'metric': 'node_network_transmit_bytes_total', 'rate': True, 'by': ['host'], 'scale': 8 / 1e6}},
    {'name': 'service_cpu', 'stage': 'host', 'title': 'PC · 서비스별 CPU', 'unit': '코어',
     'spec': {'metric': 'container_cpu_usage_seconds_total', 'rate': True, 'by': ['host', 'service'],
              'where': {'service': '.+'}}},
    {'name': 'service_mem', 'stage': 'host', 'title': 'PC · 서비스별 메모리', 'unit': 'GiB',
     'spec': {'metric': 'container_memory_working_set_bytes', 'by': ['host', 'service'],
              'where': {'service': '.+'}, 'scale': 1 / 2 ** 30}},
    {'name': 'gen_lines', 'stage': 'gen', 'title': '발생기 발생량', 'unit': '줄/초',
     'spec': {'metric': 'oht_sim_lines_total', 'rate': True, 'by': ['host']}},
    {'name': 'agent_read', 'stage': 'agent', 'title': 'Fluent Bit 읽음', 'unit': '건/초',
     'spec': {'metric': 'fluentbit_input_records_total', 'rate': True, 'by': ['host']}},
    {'name': 'agent_sent', 'stage': 'agent', 'title': 'Fluent Bit 전송 성공', 'unit': '건/초',
     'spec': {'metric': 'fluentbit_output_proc_records_total', 'rate': True, 'by': ['host']}},
    {'name': 'agent_retries', 'stage': 'agent', 'title': 'Fluent Bit 재시도', 'unit': '회/초',
     'spec': {'metric': 'fluentbit_output_retries_total', 'rate': True, 'by': ['host']}},
    {'name': 'lb_requests', 'stage': 'lb', 'title': 'LB 수집 요청(응답 코드별)', 'unit': '건/초',
     'spec': {'metric': 'oht_lb_http_requests_total', 'rate': True, 'by': ['status'], 'where': {'route': 'ingest'}}},
    {'name': 'lb_connections', 'stage': 'lb', 'title': 'LB 열린 연결', 'unit': '개',
     'spec': {'metric': 'nginx_connections_active', 'by': ['host']}},
    {'name': 'lb_client_wait', 'stage': 'lb', 'title': 'LB 앞단 대기 평균(발생기 → LB 본문 수신)', 'unit': '초',
     'spec': {'metric': 'oht_lb_http_client_seconds_sum', 'per': 'oht_lb_http_client_seconds_count', 'rate': True, 'by': ['host']}},
    {'name': 'lb_upstream_time', 'stage': 'lb', 'title': 'LB 뒷단 응답 평균(LB → ingest)', 'unit': '초',
     'spec': {'metric': 'oht_lb_http_upstream_seconds_sum', 'per': 'oht_lb_http_upstream_seconds_count', 'rate': True, 'by': ['host']}},
    {'name': 'ingest_requests', 'stage': 'ingest', 'title': 'ingest 요청(결과별)', 'unit': '건/초',
     'spec': {'metric': 'oht_ingest_requests_total', 'rate': True, 'by': ['host', 'result']}},
    {'name': 'ingest_records', 'stage': 'ingest', 'title': 'ingest 수락 레코드', 'unit': '건/초',
     'spec': {'metric': 'oht_ingest_records_total', 'rate': True, 'by': ['host']}},
    {'name': 'ingest_inflight', 'stage': 'ingest', 'title': 'ingest 처리 중 요청', 'unit': '개',
     'spec': {'metric': 'oht_ingest_inflight_requests', 'by': ['host']}},
    {'name': 'kafka_lag', 'stage': 'kafka', 'title': 'Kafka 밀림(샤드별)', 'unit': '건',
     'spec': {'metric': 'kafka_consumergroup_lag', 'by': ['host']}},
    {'name': 'kafka_oldest', 'stage': 'kafka', 'title': '가장 오래된 미처리 나이', 'unit': '초',
     'spec': {'metric': 'oht_queue_oldest_unprocessed_seconds', 'by': ['host'], 'combine': 'max'}},
    {'name': 'store_records', 'stage': 'store', 'title': 'store 처리 레코드', 'unit': '건/초',
     'spec': {'metric': 'oht_pipeline_records_total', 'rate': True, 'by': ['host']}},
    {'name': 'store_writers_busy', 'stage': 'store', 'title': 'store 바쁜 INSERT 자리(writer)', 'unit': '개',
     'spec': {'metric': 'oht_store_writers_busy', 'by': ['host']}},
    {'name': 'store_insert_rate', 'stage': 'store', 'title': 'store INSERT 횟수', 'unit': '건/초',
     'spec': {'metric': 'oht_store_insert_seconds_count', 'rate': True, 'by': ['host']}},
    {'name': 'store_insert_seconds', 'stage': 'store', 'title': 'store INSERT 한 건 평균 소요', 'unit': '초',
     'spec': {'metric': 'oht_store_insert_seconds_sum', 'per': 'oht_store_insert_seconds_count', 'rate': True, 'by': ['host']}},
    {'name': 'store_batch_rows', 'stage': 'store', 'title': 'store INSERT 한 건 평균 행 수', 'unit': '행',
     'spec': {'metric': 'oht_store_batch_rows_sum', 'per': 'oht_store_batch_rows_count', 'rate': True, 'by': ['host']}},
    {'name': 'store_gather_closed', 'stage': 'store', 'title': 'store 묶음이 닫힌 사유', 'unit': '회/초',
     'spec': {'metric': 'oht_store_gather_closed_total', 'rate': True, 'by': ['reason']}},
    {'name': 'store_stage_busy', 'stage': 'store', 'title': 'store 단계별 쓴 시간(초당 초 — 워커 합)', 'unit': '초/초',
     'spec': {'metric': 'oht_pipeline_stage_seconds_sum', 'rate': True, 'by': ['host', 'stage']}},
    {'name': 'store_insert_phase', 'stage': 'store', 'title': 'store INSERT 단계별 평균 소요(write 전송 · end 확인 대기)', 'unit': '초',
     'spec': {'metric': 'oht_store_insert_phase_seconds_sum', 'per': 'oht_store_insert_phase_seconds_count', 'rate': True,
              'by': ['host', 'phase']}},
    {'name': 'store_poll_idle', 'stage': 'store', 'title': 'store 소비자가 poll 에서 쉰 비율', 'unit': '비율',
     'spec': {'metric': 'kafka_consumer_poll_idle_ratio_avg', 'by': ['host'], 'combine': 'avg'}},
    {'name': 'db_inserted_rows', 'stage': 'db', 'title': 'ClickHouse 삽입', 'unit': '행/초',
     'spec': {'metric': 'ClickHouseProfileEvents_InsertedRows', 'rate': True, 'by': ['host']}},
    {'name': 'db_merged_rows', 'stage': 'db', 'title': 'ClickHouse 병합', 'unit': '행/초',
     'spec': {'metric': 'ClickHouseProfileEvents_MergedRows', 'rate': True, 'by': ['host']}},
    {'name': 'db_insert_queries', 'stage': 'db', 'title': 'ClickHouse INSERT 질의', 'unit': '건/초',
     'spec': {'metric': 'ClickHouseProfileEvents_InsertQuery', 'rate': True, 'by': ['host']}},
    {'name': 'db_parts_active', 'stage': 'db', 'title': 'ClickHouse 활성 part 수', 'unit': '개',
     'spec': {'metric': 'ClickHouseMetrics_PartsActive', 'by': ['host']}},
    {'name': 'db_merges_running', 'stage': 'db', 'title': 'ClickHouse 진행 중 병합', 'unit': '개',
     'spec': {'metric': 'ClickHouseMetrics_Merge', 'by': ['host']}},
    {'name': 'db_delayed_inserts', 'stage': 'db', 'title': 'ClickHouse 지연된 INSERT', 'unit': '건/초',
     'spec': {'metric': 'ClickHouseProfileEvents_DelayedInserts', 'rate': True, 'by': ['host']}},
    {'name': 'db_cpu_user', 'stage': 'db', 'title': 'ClickHouse 가 본 CPU 사용률(전체 코어 대비 0~1)', 'unit': '비율',
     'spec': {'metric': 'ClickHouseAsyncMetrics_OSUserTimeNormalized', 'by': ['host']}},
]


# ── 읽기 ────────────────────────────────────────────────────────────────────────────────
def parse_iso(text: str) -> float:
    return dt.datetime.fromisoformat(text.replace('Z', '+00:00')).timestamp()


def load_json(path: Path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def key_table(doc: dict) -> dict[str, dict]:
    """key_metrics 기록 → {지표 id: 행}. 오류 난 지표는 error 만 남긴다."""
    out = {}
    for r in doc.get('metrics', []):
        row = {'n': r['n'], 'title': r['title'], 'unit': r['unit'], 'better': r['better'], 'kind': r['kind'], 'part': r.get('part')}
        if r.get('error'):
            row['error'] = r['error']
        elif r['kind'] == 'total':
            row['total'] = r.get('total')
        else:
            row.update({'avg': sx.sig(r.get('avg')), 'max': sx.sig(r.get('max')), 'coverage': r.get('coverage')})
        out[r['id']] = row
    return out


def round_window(key_doc: dict) -> tuple[tuple[float, float], tuple[float, float]]:
    """(전체 구간, 활동 구간). 활동 구간 = 수신 · 저장이 있던 칸(key_metrics 가 정한 것). 드릴다운은 활동 구간에서 계산한다."""
    w = key_doc['window']
    full = (parse_iso(w['start']), parse_iso(w['end']))
    act = key_doc.get('active') or {}
    active = (parse_iso(act['from']), parse_iso(act['to'])) if act.get('from') and act.get('to') else full
    return full, active


# ── 판정 ────────────────────────────────────────────────────────────────────────────────
def judge_value(cur, base, better: str, tolerance: float = TOLERANCE_PCT) -> dict:
    """값 하나의 변화 판정. better: up(클수록 좋음) · down(작을수록 좋음)."""
    if cur is None or base is None:
        return {'cur': cur, 'base': base, 'deltaPct': None, 'verdict': '판정 불가'}
    if base == 0:
        if cur == 0:
            return {'cur': cur, 'base': base, 'deltaPct': 0.0, 'verdict': '동일'}
        return {'cur': cur, 'base': base, 'deltaPct': None, 'verdict': '개선' if (cur > 0) == (better == 'up') else '악화'}
    delta = (cur - base) / abs(base) * 100
    if abs(delta) < tolerance:
        verdict = '동일'
    else:
        verdict = '개선' if (delta > 0) == (better == 'up') else '악화'
    return {'cur': cur, 'base': base, 'deltaPct': round(delta, 2), 'verdict': verdict}


def judge(cur: dict, base: dict | None, tolerance: float = TOLERANCE_PCT) -> dict:
    """핵심 지표 10의 판정표. 평균이 대표 판정이고 상한은 참고로 같이 둔다(유실은 합계 하나)."""
    metrics, counts = {}, {'개선': 0, '악화': 0, '동일': 0, '판정 불가': 0}
    if base:
        for mid, row in cur.items():
            b = base.get(mid) or {}
            if row.get('error') or b.get('error'):
                metrics[mid] = {'verdict': '판정 불가', 'reason': '지표 질의 오류'}
            elif row['kind'] == 'total':
                metrics[mid] = {'field': 'total', **judge_value(row.get('total'), b.get('total'), row['better'], tolerance)}
            else:
                avg = judge_value(row.get('avg'), b.get('avg'), row['better'], tolerance)
                mx = judge_value(row.get('max'), b.get('max'), row['better'], tolerance)
                metrics[mid] = {'field': 'avg', **avg, 'max': mx}
            counts[metrics[mid]['verdict']] += 1
    guardrails = []
    lost = (cur.get('lost') or {}).get('total')
    if lost is None:
        guardrails.append({'id': 'lost', 'state': '판정 불가', 'detail': '유실 지표가 없다'})
    else:
        guardrails.append({'id': 'lost', 'state': '통과' if lost == 0 else '위반', 'value': lost, 'detail': '유실 확정 0건이어야 한다'})
    reject = (cur.get('reject_pct') or {}).get('avg')
    if reject is not None:
        guardrails.append({'id': 'reject_pct', 'state': '통과' if reject < REJECT_WARN_PCT else '주의', 'value': reject,
                           'detail': f'수집 거절 · 오류율 평균 {REJECT_WARN_PCT}% 미만(초기값)'})
    return {'tolerancePct': tolerance, 'metrics': metrics, 'counts': counts if base else None, 'guardrails': guardrails}


# ── 신호 · 구간 ─────────────────────────────────────────────────────────────────────────
def stage_view(archive: Path) -> dict:
    """보관본 summary.json + signals/definitions.json → 구간 신호등 · 먼저 빨개진 순서 · 주의/위험 신호."""
    archive = Path(archive)
    summary = load_json(archive / 'summary.json')
    defs_path = archive / 'signals' / 'definitions.json'
    defs = {d['id']: d for d in load_json(defs_path).get('signals', [])} if defs_path.exists() else {}
    stages = summary.get('stages', [])
    order = sorted((s for s in stages if s.get('first_crit')), key=lambda s: s['first_crit'])
    signals, normal = {}, []
    for s in summary.get('signals', []):
        if STATE_RANK.get(s.get('worst'), 0) <= 0:
            normal.append(s['id'])
            continue
        d = defs.get(s['id'], {})
        signals[s['id']] = {
            'stage': s.get('stage'), 'title': s.get('title'), 'worst': s.get('worst'), 'first_crit': s.get('first_crit'),
            'crit_points': s.get('crit_points'), 'warn_points': s.get('warn_points'),
            'min': sx.sig(s.get('min')), 'max': sx.sig(s.get('max')), 'last': sx.sig(s.get('last')),
            'rule': d.get('rule'), 'kind': d.get('kind'), 'what': d.get('what'), 'risk': d.get('risk'), 'action': d.get('action')}
    return {'stages': {s['stage']: {k: s.get(k) for k in ('title', 'worst', 'first_warn', 'first_crit', 'last', 'points')} for s in stages},
            'stage_order': [{'stage': s['stage'], 'first_crit': s['first_crit']} for s in order],
            'signals': signals, 'signals_normal': sorted(normal)}


# ── 드릴다운 ────────────────────────────────────────────────────────────────────────────
def run_drills(archive: Path, window: tuple[float, float], stats: tuple[str, ...] = ('avg', 'max', 'p95', 'last')) -> tuple[dict, list[str]]:
    """DRILLS 전부 계산. (결과, 이 보관본에 없어 건너뛴 드릴다운 이름)."""
    out, missing = {}, []
    for d in DRILLS:
        try:
            rows = sx.group_stats(archive, d['spec'], window)
        except sx.SeriesError:
            rows = []
        if not rows:
            missing.append(d['name'])
            continue
        rows.sort(key=lambda r: -(r['max'] or 0))
        entry = {'title': d['title'], 'unit': d['unit'], 'stage': d['stage'], 'spec': d['spec'],
                 'groups': {r['key']: {k: r[k] for k in stats} for r in rows[:DRILL_TOP]}}
        if len(rows) > DRILL_TOP:
            entry['omitted'] = len(rows) - DRILL_TOP
        out[d['name']] = entry
    return out, missing


# ── 지난 제안 채점 ──────────────────────────────────────────────────────────────────────
OPS = {'<=': lambda a, b: a <= b, '>=': lambda a, b: a >= b, '<': lambda a, b: a < b, '>': lambda a, b: a > b}


def grade(prev_claims: dict | None, key: dict) -> list[dict]:
    """직전 회차 제안서의 예상(expect)을 이번 핵심 지표로 채점한다. 어느 안을 사람이 채택했는지는 계획 문서를 읽고 AI 가 판단한다."""
    out = []
    for p in (prev_claims or {}).get('proposals', []):
        checks = []
        for e in p.get('expect', []):
            actual = (key.get(e.get('metric')) or {}).get(e.get('field'))
            ok = None if actual is None or e.get('op') not in OPS else bool(OPS[e['op']](actual, e['value']))
            checks.append({**e, 'actual': actual, 'hit': ok})
        hits = [c['hit'] for c in checks if c['hit'] is not None]
        out.append({'id': p.get('id'), 'title': p.get('title'), 'checks': checks,
                    'result': '판정 불가' if not hits else ('적중' if all(hits) else ('부분 적중' if any(hits) else '빗나감'))})
    return out


# ── 묶기 ────────────────────────────────────────────────────────────────────────────────
def catalog(archive: Path) -> dict:
    idx_path = Path(archive) / 'series_index.json'
    if not idx_path.exists():
        return {}
    idx = load_json(idx_path)
    prefixes: dict[str, int] = {}
    for name in idx:
        p = name.split('_')[0]
        prefixes[p] = prefixes.get(p, 0) + 1
    return {'metrics': len(idx), 'series': sum(v.get('series', 0) for v in idx.values()),
            'samples': sum(v.get('samples', 0) for v in idx.values()),
            'by_prefix': dict(sorted(prefixes.items(), key=lambda kv: -kv[1]))}


def _round_part(info: dict, key_doc: dict) -> dict:
    full, active = round_window(key_doc)
    return {'id': info['id'], 'label': key_doc.get('label'), 'note': key_doc.get('note'),
            'window': key_doc['window'], 'activeSeconds': (key_doc.get('active') or {}).get('seconds'),
            'drillWindow': {'start': dt.datetime.fromtimestamp(active[0], dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
                            'end': dt.datetime.fromtimestamp(active[1], dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')}}


def build(cur: dict, base: dict | None, prev_claims: dict | None = None, tolerance: float = TOLERANCE_PCT) -> dict:
    """cur · base = {'id', 'archive'(폴더), 'key_metrics'(파일), 'snapshot'(dict)}. base 는 없을 수 있다(첫 회차)."""
    key_doc = load_json(cur['key_metrics'])
    key = key_table(key_doc)
    _, active = round_window(key_doc)
    view = stage_view(cur['archive'])
    drill, missing = run_drills(cur['archive'], active)
    ev = {'tool': 'ai_loop.evidence', 'version': 1, 'round': _round_part(cur, key_doc), 'baseline': None,
          'key': key, 'baseline_key': None, 'verdict': None, **view, 'baseline_signals': None,
          'drill': drill, 'drill_missing': missing, 'baseline_drill': None,
          'snapshot': cur.get('snapshot'), 'snapshot_diff': [], 'prev': None, 'catalog': catalog(cur['archive'])}
    base_key = None
    if base:
        base_doc = load_json(base['key_metrics'])
        base_key = key_table(base_doc)
        _, base_active = round_window(base_doc)
        base_view = stage_view(base['archive'])
        base_drill, _ = run_drills(base['archive'], base_active, stats=('avg', 'max'))
        ev['baseline'] = _round_part(base, base_doc)
        ev['baseline_key'] = base_key
        ev['baseline_signals'] = {'stages': {k: v['worst'] for k, v in base_view['stages'].items()},
                                  'signals': {k: {'worst': v['worst'], 'max': v['max']} for k, v in base_view['signals'].items()}}
        ev['baseline_drill'] = {k: {'unit': v['unit'], 'groups': v['groups']} for k, v in base_drill.items()}
        ev['snapshot_diff'] = snap_mod.diff(base.get('snapshot'), cur.get('snapshot') or {})
        cv = ((cur.get('snapshot') or {}).get('generator') or {}).get('vehicles')
        bv = ((base.get('snapshot') or {}).get('generator') or {}).get('vehicles')
        ev['comparable'] = {'vehicles': {'cur': cv, 'base': bv, 'same': cv == bv},
                            'activeSeconds': {'cur': ev['round']['activeSeconds'], 'base': ev['baseline']['activeSeconds']}}
    ev['verdict'] = judge(key, base_key, tolerance)
    if prev_claims:
        ev['prev'] = {'round': prev_claims.get('round'), 'bottleneck': prev_claims.get('bottleneck'), 'grades': grade(prev_claims, key)}
    return ev


def resolve(evidence: dict, ref: str):
    """'key/stored/avg' → 값. 없으면 KeyError(경로를 메시지에 담는다)."""
    node = evidence
    for part in ref.split('/'):
        if isinstance(node, list):
            node = node[int(part)]
        elif isinstance(node, dict) and part in node:
            node = node[part]
        elif isinstance(node, dict) and isinstance(node.get('groups'), dict) and part in node['groups']:
            node = node['groups'][part]          # drill/<이름>/<그룹>/<통계> — 'groups' 는 생략해도 된다
        else:
            raise KeyError(ref)
    return node
