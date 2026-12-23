#!/usr/bin/env python3
"""OPS-814 · 관측기(O) 실험 기록 보관 — Prometheus 에 들어온 **모든 계열의 원시 표본**과 OPS-806 신호 판정, 수집 대상 상태,
서버 메타데이터, 관측 컨테이너 로그를 실험 구간 단위로 파일에 남긴다. 사후 분석(병목 구간 · 원인)이 이 폴더만으로 되게 한다.
표준 라이브러리만 쓴다.

왜: 관측기의 Prometheus 는 30일 보존 named volume 에만 이력을 두고, Grafana 는 지금 화면만 보여 준다. 실험이 끝나면
    "어느 구간이 언제부터 빨갰는지"를 다시 꺼내 볼 산출물이 없다. 이 도구는 실험 구간의 TSDB 내용을 그대로 꺼내 둔다.

무엇을 남기나 (archive 폴더 하나):
  manifest.json              구간 · 서버 주소(계정 없음) · 시계 오차 · 건수 · 실행 인자 · 메모
  samples/<metric>.jsonl.gz  지표마다 한 파일. 한 줄 = 계열 하나 {"metric","labels","t":[초],"v":[값]} — 보간 없는 원시 표본 전부
  series_index.json          지표 → 계열 수 · 표본 수 · 라벨 키 · 파일 이름
  signals/<id>.json          OPS-806 신호(signals.py)의 값 · 상태(0 정상 1 주의 2 위험) 시계열, 호스트 전체 + 호스트별
  signals/stages.json        구간(발생기 … API) 신호등 · 관측 범위 상태 시계열
  signals/definitions.json   신호 · 구간 정의(임계값 · 설명)를 같이 둬 저장소 없이도 읽히게 한다
  meta/*.json                targets · metadata · buildinfo · runtimeinfo · tsdb · flags · config · grafana health · annotations
  logs/<service>.log         관측 컨테이너(prometheus · grafana) 로그(docker 가 있을 때만). 로그 원문(OHT)은 이 경로에 없다
  runs.json                  oht_sim_running 전이로 복원한 발생기 실행 구간
  summary.json · README.md   구간별 최악 상태 · 처음 위험이 된 시각 · 계열/표본 수 · 대상 up/down · 읽는 법

사용 (프로젝트 루트):
  python bench/obs/archive_experiment.py --last 2h --label 3pc-1000dev --note "S .7 G .10"
  python bench/obs/archive_experiment.py --start 2026-10-30T05:00:00Z --end 2026-10-30T06:30:00Z --label run1
  python bench/obs/archive_experiment.py --follow --interval 300 --label run2      # 실험 중 5분마다 덧붙임(Ctrl+C 로 종료)
  python bench/obs/archive_experiment.py csv --archive data/obs-archive/run1_… --metric oht_queue_lag
  python bench/obs/archive_experiment.py summary --archive data/obs-archive/run1_…

- 서버 주소 · 계정은 infra/observability/.env(OHT_OBS_BIND_IP · 포트 · OHT_OBS_SECRETS_DIR · OHT_OBS_GRAFANA_DS_USER)에서 읽고
  비밀번호는 <secrets>/grafana.password 파일에서 읽는다. 어떤 출력에도 비밀번호를 쓰지 않는다.
- 출력은 이 저장소의 data/ 아래에만 쓴다(시험 산출물 규칙, sample_stats.py 와 같다).
- --follow 는 실험 중 보험이다. 전송 지연(remote_write 재시도)으로 늦게 들어온 표본은 다음 회차에 포함되지 않을 수 있으므로
  실험이 끝난 뒤 같은 구간을 한 번 더 one-shot 으로 보관하는 것이 완전하다(README 에 적는다).
"""
from __future__ import annotations

import argparse
import base64
import csv
import datetime as dt
import gzip
import json
import math
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DASHGEN = ROOT / 'infra' / 'observability' / 'grafana' / 'dashgen'
TOOL_VERSION = '0.1'
DEFAULT_STEP = 15                 # 보관한 신호를 평가하는 기본 간격(초). 원시 표본은 수집 시각 그대로 보관한다.
RAW_CHUNK_S = 30 * 60             # 원시 표본 질의 한 번의 구간
RANGE_MAX_POINTS = 10_000         # query_range 한도 11,000 보다 아래
PRIVACY_RE = re.compile(r'[/\\]|\.jsonl|\.log\b|data/')   # verify_observability L1 과 같은 기준
SAFE_NAME_RE = re.compile(r'[^A-Za-z0-9_.-]')
HTTP_RETRIES = 4                  # 연결 실패 재시도 횟수(HTTP 오류 응답은 재시도하지 않음). 이 PC 의 일시 winsock 오류(10014 · 10051) 대비


# ── 시각 · 구간 ────────────────────────────────────────────────────────────────────────
def parse_duration(text: str) -> float:
    """'90s' '30m' '2h' '1d' '1h30m' → 초."""
    units = {'s': 1, 'm': 60, 'h': 3600, 'd': 86400}
    total = 0.0
    pos = 0
    for m in re.finditer(r'(\d+(?:\.\d+)?)([smhd])', text):
        if m.start() != pos:
            break
        total += float(m.group(1)) * units[m.group(2)]
        pos = m.end()
    if pos != len(text) or total <= 0:
        raise ValueError(f'invalid duration: {text!r}')
    return total


def parse_when(text: str, now: float | None = None) -> float:
    """ISO 8601(Z 또는 오프셋, 없으면 UTC) · 'now' · 'now-30m' · '-30m' → epoch 초."""
    now = time.time() if now is None else now
    t = text.strip()
    if t == 'now':
        return now
    if t.startswith('now-'):
        return now - parse_duration(t[4:])
    if t.startswith('-'):
        return now - parse_duration(t[1:])
    if re.fullmatch(r'\d+(\.\d+)?', t):
        return float(t)
    iso = t.replace('Z', '+00:00')
    d = dt.datetime.fromisoformat(iso)
    if d.tzinfo is None:
        d = d.replace(tzinfo=dt.timezone.utc)
    return d.timestamp()


def iso(ts: float) -> str:
    return dt.datetime.fromtimestamp(ts, dt.timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z')


def stamp(ts: float) -> str:
    return dt.datetime.fromtimestamp(ts, dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')


def chunks(start: float, end: float, size: float) -> list[tuple[float, float]]:
    out = []
    s = start
    while s < end:
        e = min(s + size, end)
        out.append((s, e))
        s = e
    return out


def safe_name(metric: str) -> str:
    return SAFE_NAME_RE.sub('__', metric)


def ensure_under_data(path: Path) -> Path:
    p = path.resolve()
    if not p.is_relative_to((ROOT / 'data').resolve()):
        raise SystemExit(f'output must be under {ROOT / "data"} (got {p})')
    return p


# ── 설정 파일(.env) ────────────────────────────────────────────────────────────────────
def read_env_file(path: Path) -> dict[str, str]:
    out = {}
    if not path.is_file():
        return out
    for line in path.read_text(encoding='utf-8', errors='replace').splitlines():
        line = line.strip()
        if not line or line.startswith('#') or '=' not in line:
            continue
        k, _, v = line.partition('=')
        out[k.strip()] = v.strip().strip('"').strip("'")
    return out


def resolve_connection(a: argparse.Namespace) -> dict:
    """주소 · 계정을 인자 > .env 순으로 정한다. 비밀번호는 돌려주되 어디에도 기록하지 않는다."""
    env = read_env_file(Path(a.env_file)) if a.env_file else {}
    bind = env.get('OHT_OBS_BIND_IP', '127.0.0.1')
    prom = a.prometheus or f"http://{bind}:{env.get('OHT_OBS_PROMETHEUS_PORT', '9090')}"
    graf = a.grafana or f"http://{bind}:{env.get('OHT_OBS_GRAFANA_PORT', '3000')}"
    user = a.prom_user or env.get('OHT_OBS_GRAFANA_DS_USER', 'grafana')
    password = a.prom_password
    if password is None:
        pw_file = a.prom_password_file
        if pw_file is None:
            secrets = env.get('OHT_OBS_SECRETS_DIR', './observability/secrets.example')
            pw_file = str((ROOT / 'infra' / secrets).resolve() / f'{user}.password')
        p = Path(pw_file)
        if p.is_file():
            password = p.read_text(encoding='utf-8').strip()
    return {'prometheus': prom.rstrip('/'), 'grafana': graf.rstrip('/'), 'user': user, 'password': password}


# ── HTTP ───────────────────────────────────────────────────────────────────────────────
def http(method: str, url: str, user: str | None = None, password: str | None = None, body: bytes | None = None,
         timeout: float = 60, headers: dict | None = None) -> tuple[int, str, dict]:
    hdrs = dict(headers or {})
    if user is not None and password is not None:
        hdrs['Authorization'] = 'Basic ' + base64.b64encode(f'{user}:{password}'.encode()).decode()
    last = (0, '', {})
    for attempt in range(HTTP_RETRIES + 1):
        req = urllib.request.Request(url, data=body, method=method, headers=hdrs)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, r.read().decode('utf-8', 'replace'), dict(r.headers)
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode('utf-8', 'replace'), dict(e.headers)
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as e:
            # 이 PC(Windows)의 일시 winsock 오류(WinError 10014) · 순간 연결 실패는 짧게 쉬고 다시 시도한다.
            last = (0, str(e), {})
            if attempt < HTTP_RETRIES:
                time.sleep(1.0 * (attempt + 1))
    return last


class PromError(RuntimeError):
    pass


class Prom:
    """Prometheus HTTP API 의 필요한 부분. 모든 호출은 basic auth."""

    def __init__(self, base: str, user: str | None, password: str | None, timeout: float = 120):
        self.base = base
        self.user = user
        self.password = password
        self.timeout = timeout
        self.calls = 0

    def _get(self, path: str, params: dict | None = None, raw: bool = False):
        url = self.base + path + ('?' + urllib.parse.urlencode(params) if params else '')
        self.calls += 1
        status, text, headers = http('GET', url, self.user, self.password, timeout=self.timeout)
        if status != 200:
            raise PromError(f'{path} → http {status}: {text[:200]}')
        if raw:
            return text, headers
        doc = json.loads(text)
        if doc.get('status') != 'success':
            raise PromError(f'{path} → {doc.get("errorType")}: {doc.get("error")}')
        return doc['data']

    def _post(self, path: str, params: dict):
        body = urllib.parse.urlencode(params).encode()
        self.calls += 1
        status, text, _ = http('POST', self.base + path, self.user, self.password, body=body, timeout=self.timeout,
                               headers={'Content-Type': 'application/x-www-form-urlencoded'})
        if status != 200:
            raise PromError(f'{path} → http {status}: {text[:200]}')
        doc = json.loads(text)
        if doc.get('status') != 'success':
            raise PromError(f'{path} → {doc.get("errorType")}: {doc.get("error")}')
        return doc['data']

    def ready(self) -> tuple[int, str]:
        # 11-09: O 가 같은 PC 면 192.168.0.6:9090 이 Docker Desktop 포트 프록시라 연결이 간헐적으로 즉시 거절된다(http 0). 1초 간격 3번까지.
        status, text = 0, ''
        for attempt in range(3):
            status, text, _ = http('GET', self.base + '/-/ready', self.user, self.password, timeout=10)
            if status != 0:
                break
            time.sleep(1)
        return status, text.strip()[:80]

    def server_time(self) -> float:
        """time() 질의로 서버 시계(초). HTTP Date 가 없거나 둔해서 PromQL 로 본다."""
        data = self._get('/api/v1/query', {'query': 'time()'})
        return float(data['result'][1])

    def metric_names(self, start: float, end: float) -> list[str]:
        return list(self._get('/api/v1/label/__name__/values', {'start': start, 'end': end}))

    def label_values(self, label: str, start: float, end: float, match: str | None = None) -> list[str]:
        params = {'start': start, 'end': end}
        if match:
            params['match[]'] = match
        return list(self._get(f'/api/v1/label/{label}/values', params))

    def raw_samples(self, metric: str, start: float, end: float) -> list[dict]:
        """(start, end] 의 원시 표본(보간 없음). 선택자 범위 벡터를 instant query 로 읽는다."""
        dur_ms = max(1, int(math.ceil((end - start) * 1000)))
        name = metric.replace('\\', '\\\\').replace('"', '\\"')
        expr = f'{{__name__="{name}"}}[{dur_ms}ms]'
        data = self._post('/api/v1/query', {'query': expr, 'time': repr(end)})
        return data.get('result', [])

    def query_range(self, expr: str, start: float, end: float, step: float) -> list[dict]:
        data = self._post('/api/v1/query_range', {'query': expr, 'start': repr(start), 'end': repr(end), 'step': step})
        return data.get('result', [])

    def targets(self) -> dict:
        return self._get('/api/v1/targets')

    def metadata(self) -> dict:
        return self._get('/api/v1/metadata')

    def status(self, kind: str):
        return self._get(f'/api/v1/status/{kind}')

    def series_count(self, start: float, end: float, match: str = '{__name__=~".+"}') -> int:
        return len(self._get('/api/v1/series', {'match[]': match, 'start': start, 'end': end}))


# ── 원시 표본 보관 ─────────────────────────────────────────────────────────────────────
def merge_series(chunks_results: list[list[dict]]) -> list[dict]:
    """여러 질의 결과(같은 지표)를 계열 단위로 합치고 시각 중복을 없앤다. 출력 한 항목 = {"labels", "t", "v"}."""
    merged: dict[tuple, dict] = {}
    for result in chunks_results:
        for series in result:
            labels = {k: v for k, v in series.get('metric', {}).items() if k != '__name__'}
            key = tuple(sorted(labels.items()))
            bucket = merged.setdefault(key, {'labels': labels, 'points': {}})
            for ts, val in series.get('values', []):
                bucket['points'][float(ts)] = val
    out = []
    for key in sorted(merged):
        b = merged[key]
        ts_sorted = sorted(b['points'])
        out.append({'labels': b['labels'], 't': ts_sorted, 'v': [_num(b['points'][t]) for t in ts_sorted]})
    return out


def _num(text):
    """Prometheus 는 값을 문자열로 준다. NaN · ±Inf 는 JSON 에 없으므로 문자열로 남긴다."""
    try:
        f = float(text)
    except (TypeError, ValueError):
        return text
    if math.isnan(f) or math.isinf(f):
        return str(text)
    return f


def write_metric(archive: Path, metric: str, series: list[dict], append: bool) -> dict:
    fname = safe_name(metric) + '.jsonl.gz'
    path = archive / 'samples' / fname
    path.parent.mkdir(parents=True, exist_ok=True)
    samples = 0
    label_keys: set[str] = set()
    with gzip.open(path, 'ab' if append else 'wb') as f:
        for s in series:
            samples += len(s['t'])
            label_keys.update(s['labels'])
            f.write((json.dumps({'metric': metric, 'labels': s['labels'], 't': s['t'], 'v': s['v']},
                                ensure_ascii=False, separators=(',', ':')) + '\n').encode('utf-8'))
    return {'file': 'samples/' + fname, 'series': len(series), 'samples': samples, 'label_keys': sorted(label_keys)}


def privacy_scan(series: list[dict]) -> int:
    """라벨 값에 원문 · 경로 흔적이 있는 계열 수(값 자체는 돌려주지 않는다)."""
    hits = 0
    for s in series:
        if s['labels'].get('job') == 'prometheus':      # 서버 자기 수집(handler="/api/…")은 원문과 무관
            continue
        if any(PRIVACY_RE.search(str(v)) for v in s['labels'].values()):
            hits += 1
    return hits


def export_samples(prom: Prom, archive: Path, start: float, end: float, chunk_s: float, append: bool,
                   log=print) -> tuple[dict, dict]:
    names = prom.metric_names(start, end)
    index: dict[str, dict] = {}
    totals = {'metrics': 0, 'series': 0, 'samples': 0, 'privacy_hits': 0, 'empty_metrics': 0, 'errors': []}
    for i, metric in enumerate(sorted(names), 1):
        try:
            results = [prom.raw_samples(metric, s, e) for s, e in chunks(start, end, chunk_s)]
        except PromError as e:
            # 지표 하나가 실패해도(일시 네트워크 오류 등) 나머지는 계속 보관하고, 실패 목록을 manifest 에 남긴다.
            totals['errors'].append({'metric': metric, 'error': str(e)[:200]})
            log(f'  samples: {metric} 실패 — {str(e)[:120]}')
            continue
        series = merge_series(results)
        if not series:
            totals['empty_metrics'] += 1
            continue
        info = write_metric(archive, metric, series, append)
        hits = privacy_scan(series)
        info['privacy_hits'] = hits
        index[metric] = info
        totals['metrics'] += 1
        totals['series'] += info['series']
        totals['samples'] += info['samples']
        totals['privacy_hits'] += hits
        if i % 50 == 0 or i == len(names):
            log(f'  samples: {i}/{len(names)} metrics, {totals["series"]} series, {totals["samples"]} samples')
    return index, totals


# ── OPS-806 신호 평가 ─────────────────────────────────────────────────────────────────
def load_signals():
    """infra/observability/grafana/dashgen/signals.py. 없으면 None(신호 단계 생략)."""
    if not (DASHGEN / 'signals.py').is_file():
        return None
    if str(DASHGEN) not in sys.path:
        sys.path.insert(0, str(DASHGEN))
    import signals  # noqa: E402  (dashgen 모듈)
    return signals


def host_selector(host: str | None) -> str:
    if host is None:
        return 'host=~".*"'
    return 'host="' + host.replace('\\', '\\\\').replace('"', '\\"') + '"'


def range_points(prom: Prom, expr: str, start: float, end: float, step: float) -> list[list]:
    """query_range 를 한도 아래 구간으로 나눠 [t, v] 목록 하나로(라벨 없는 결과 가정. 여러 계열이면 첫 계열)."""
    points: dict[float, object] = {}
    for s, e in chunks(start, end, step * RANGE_MAX_POINTS):
        for series in prom.query_range(expr, s, e, step)[:1]:
            for ts, val in series.get('values', []):
                points[float(ts)] = _num(val)
    return [[t, points[t]] for t in sorted(points)]


def signal_definitions(sig) -> dict:
    return {
        'signals': [{'id': s.id, 'stage': s.stage, 'title': s.title, 'kind': s.kind, 'unit': s.unit, 'warn': s.warn,
                     'crit': s.crit, 'direction': s.direction, 'strict': s.strict, 'initial': s.initial, 'rule': s.rule_text(),
                     'what': s.what, 'normal': s.normal, 'risk': s.risk, 'action': s.action, 'basis': s.basis,
                     'expr': s.q(sig.H_ANY), 'state_expr': s.state(sig.H_ANY)} for s in sig.SIGNALS],
        'stages': [{'id': st.id, 'title': st.title, 'board': st.board, 'coverage': st.cov(sig.H_ANY),
                    'signals': [s.id for s in st.signals]} for st in sig.STAGES],
        'state_legend': {'-1': '미배치(대상 없음)', '0': '정상', '1': '주의', '2': '위험'},
    }


def export_signals(prom: Prom, sig, archive: Path, start: float, end: float, step: float, hosts: list[str],
                   append: bool, log=print) -> dict:
    out_dir = archive / 'signals'
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / 'definitions.json').write_text(json.dumps(signal_definitions(sig), ensure_ascii=False, indent=1) + '\n',
                                              encoding='utf-8')
    scopes: list[tuple[str, str | None]] = [('all', None)] + [(h, h) for h in hosts]
    stats = {'signals': 0, 'stages': 0, 'errors': []}
    for s in sig.SIGNALS:
        doc = _load_json(out_dir / f'{s.id}.json') if append else None
        doc = doc or {'id': s.id, 'stage': s.stage, 'title': s.title, 'step': step, 'scopes': {}}
        for name, host in scopes:
            sel = host_selector(host)
            try:
                value = range_points(prom, s.q(sel), start, end, step)
                state = range_points(prom, s.state(sel), start, end, step)
            except PromError as e:
                stats['errors'].append({'signal': s.id, 'scope': name, 'error': str(e)[:200]})
                continue
            scope = doc['scopes'].setdefault(name, {'value': [], 'state': []})
            scope['value'] = _merge_points(scope['value'], value)
            scope['state'] = _merge_points(scope['state'], state)
        (out_dir / f'{s.id}.json').write_text(json.dumps(doc, ensure_ascii=False, separators=(',', ':')) + '\n',
                                              encoding='utf-8')
        stats['signals'] += 1
    stages_doc = (_load_json(out_dir / 'stages.json') if append else None) or {'step': step, 'stages': {}}
    for st in sig.STAGES:
        entry = stages_doc['stages'].setdefault(st.id, {'title': st.title, 'scopes': {}})
        for name, host in scopes:
            sel = host_selector(host)
            try:
                status = range_points(prom, st.status(sel), start, end, step)
                coverage = range_points(prom, st.coverage_state(sel), start, end, step)
            except PromError as e:
                stats['errors'].append({'stage': st.id, 'scope': name, 'error': str(e)[:200]})
                continue
            scope = entry['scopes'].setdefault(name, {'status': [], 'coverage': []})
            scope['status'] = _merge_points(scope['status'], status)
            scope['coverage'] = _merge_points(scope['coverage'], coverage)
        stats['stages'] += 1
    (out_dir / 'stages.json').write_text(json.dumps(stages_doc, ensure_ascii=False, separators=(',', ':')) + '\n',
                                         encoding='utf-8')
    log(f'  signals: {stats["signals"]} signals × {len(scopes)} scopes, {stats["stages"]} stages, {len(stats["errors"])} errors')
    return stats


def _merge_points(old: list[list], new: list[list]) -> list[list]:
    pts = {float(t): v for t, v in old}
    pts.update({float(t): v for t, v in new})
    return [[t, pts[t]] for t in sorted(pts)]


def _load_json(path: Path):
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text(encoding='utf-8'))
    except json.JSONDecodeError:
        return None


# ── 메타데이터 · 로그 · 실행 구간 ────────────────────────────────────────────────────
def export_meta(prom: Prom, conn: dict, archive: Path, start: float, end: float, log=print) -> dict:
    meta_dir = archive / 'meta'
    meta_dir.mkdir(parents=True, exist_ok=True)
    got = {}
    for name, fn in (('targets', prom.targets), ('metadata', prom.metadata),
                     ('buildinfo', lambda: prom.status('buildinfo')), ('runtimeinfo', lambda: prom.status('runtimeinfo')),
                     ('tsdb', lambda: prom.status('tsdb')), ('flags', lambda: prom.status('flags'))):
        try:
            doc = fn()
            (meta_dir / f'{name}.json').write_text(json.dumps(doc, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
            got[name] = True
        except (PromError, json.JSONDecodeError) as e:
            got[name] = f'error: {str(e)[:120]}'
    try:
        cfg = prom.status('config')
        (meta_dir / 'config.yml').write_text(cfg.get('yaml', ''), encoding='utf-8')
        got['config'] = True
    except PromError as e:
        got['config'] = f'error: {str(e)[:120]}'
    # targets 이력(follow 때마다 덧붙임) — up 과 달리 lastError · lastScrapeDuration 이 남는다.
    try:
        t = prom.targets()
        row = {'at': iso(time.time()), 'active': [
            {'job': a.get('labels', {}).get('job'), 'instance': a.get('labels', {}).get('instance'),
             'host': a.get('labels', {}).get('host'), 'health': a.get('health'), 'lastError': a.get('lastError'),
             'lastScrape': a.get('lastScrape'), 'lastScrapeDuration': a.get('lastScrapeDuration')}
            for a in t.get('activeTargets', [])]}
        with (meta_dir / 'targets_history.jsonl').open('a', encoding='utf-8') as f:
            f.write(json.dumps(row, ensure_ascii=False) + '\n')
    except PromError:
        pass
    # Grafana: health 와 annotation(장애 주입 표시). 익명 Viewer 로 읽는다.
    status, text, _ = http('GET', conn['grafana'] + '/api/health', timeout=10)
    (meta_dir / 'grafana_health.json').write_text(json.dumps({'http': status, 'body': text[:500]}, ensure_ascii=False, indent=1) + '\n',
                                                  encoding='utf-8')
    got['grafana_health'] = status
    q = urllib.parse.urlencode({'from': int(start * 1000), 'to': int(end * 1000), 'limit': 1000})
    status, text, _ = http('GET', conn['grafana'] + '/api/annotations?' + q, timeout=20)
    if status == 200:
        (meta_dir / 'grafana_annotations.json').write_text(text + '\n', encoding='utf-8')
    got['grafana_annotations'] = status
    log(f'  meta: ' + ', '.join(f'{k}={v if v is not True else "ok"}' for k, v in got.items()))
    return got


def export_container_logs(archive: Path, project: str, start: float, end: float, docker: str = 'docker', log=print) -> dict:
    """관측 compose project 의 컨테이너 로그(docker 가 없으면 건너뜀). OHT 로그 원문은 Prometheus · Grafana 로그에 없다."""
    out = {}
    try:
        proc = subprocess.run([docker, 'ps', '--filter', f'label=com.docker.compose.project={project}',
                               '--format', '{{.ID}}\t{{.Label "com.docker.compose.service"}}'],
                              capture_output=True, text=True, encoding='utf-8', errors='replace', timeout=30)
    except (OSError, subprocess.TimeoutExpired) as e:
        log(f'  logs: docker unavailable ({type(e).__name__})')
        return {'skipped': type(e).__name__}
    if proc.returncode != 0:
        log(f'  logs: docker ps failed ({proc.stderr.strip()[:120]})')
        return {'skipped': 'docker ps failed'}
    logs_dir = archive / 'logs'
    logs_dir.mkdir(parents=True, exist_ok=True)
    for line in proc.stdout.splitlines():
        cid, _, svc = line.partition('\t')
        if not cid or not svc:
            continue
        p = subprocess.run([docker, 'logs', '--timestamps', '--since', iso(start), '--until', iso(end), cid.strip()],
                           capture_output=True, text=True, encoding='utf-8', errors='replace', timeout=120)
        text = (p.stdout or '') + (p.stderr or '')
        with (logs_dir / f'{svc.strip()}.log').open('a', encoding='utf-8') as f:
            f.write(f'# ---- {iso(start)} .. {iso(end)} ({cid.strip()[:12]}) ----\n')
            f.write(text)
        out[svc.strip()] = len(text.splitlines())
    log(f'  logs: ' + (', '.join(f'{k}={v} lines' for k, v in out.items()) or 'no containers'))
    return out


def detect_runs(series: list[dict]) -> list[dict]:
    """oht_sim_running 계열(호스트별)에서 1 이 이어진 구간을 실행으로 본다. 표본이 끊기면 그 자리에서 닫는다."""
    runs = []
    for s in series:
        host = s['labels'].get('host', '')
        open_at = None
        prev_t = None
        for t, v in zip(s['t'], s['v']):
            on = isinstance(v, (int, float)) and v >= 1
            if on and open_at is None:
                open_at = t
            elif not on and open_at is not None:
                runs.append({'host': host, 'start': iso(open_at), 'end': iso(prev_t if prev_t is not None else t),
                             'seconds': round((prev_t if prev_t is not None else t) - open_at)})
                open_at = None
            prev_t = t
        if open_at is not None:
            runs.append({'host': host, 'start': iso(open_at), 'end': iso(prev_t), 'seconds': round(prev_t - open_at),
                         'open': True})
    return sorted(runs, key=lambda r: (r['start'], r['host']))


# ── 요약 · README ──────────────────────────────────────────────────────────────────────
STATE_NAME = {-1: '미배치', 0: '정상', 1: '주의', 2: '위험'}


def summarize_stages(stages_doc: dict | None) -> list[dict]:
    rows = []
    for sid, entry in (stages_doc or {}).get('stages', {}).items():
        scope = entry.get('scopes', {}).get('all', {})
        worst, first_warn, first_crit, last_state = -1, None, None, None
        counts = {-1: 0, 0: 0, 1: 0, 2: 0}
        for t, v in scope.get('status', []):
            if not isinstance(v, (int, float)):
                continue
            st = int(v)
            counts[st] = counts.get(st, 0) + 1
            last_state = st
            if st > worst:
                worst = st
            if st >= 1 and first_warn is None:
                first_warn = t
            if st >= 2 and first_crit is None:
                first_crit = t
        rows.append({'stage': sid, 'title': entry.get('title'), 'worst': STATE_NAME.get(worst, str(worst)),
                     'first_warn': iso(first_warn) if first_warn else None, 'first_crit': iso(first_crit) if first_crit else None,
                     'last': STATE_NAME.get(last_state, None) if last_state is not None else None,
                     'points': {STATE_NAME[k]: v for k, v in counts.items() if v}})
    return rows


def summarize_signals(archive: Path) -> list[dict]:
    rows = []
    sig_dir = archive / 'signals'
    if not sig_dir.is_dir():
        return rows
    for path in sorted(sig_dir.glob('*.json')):
        if path.name in ('definitions.json', 'stages.json'):
            continue
        doc = _load_json(path) or {}
        scope = doc.get('scopes', {}).get('all', {})
        values = [v for _, v in scope.get('value', []) if isinstance(v, (int, float))]
        states = [(t, int(v)) for t, v in scope.get('state', []) if isinstance(v, (int, float))]
        worst = max((s for _, s in states), default=None)
        first_crit = next((t for t, s in states if s >= 2), None)
        rows.append({'id': doc.get('id', path.stem), 'stage': doc.get('stage'), 'title': doc.get('title'),
                     'worst': STATE_NAME.get(worst) if worst is not None else '값 없음',
                     'first_crit': iso(first_crit) if first_crit else None,
                     'crit_points': sum(1 for _, s in states if s >= 2), 'warn_points': sum(1 for _, s in states if s == 1),
                     'min': min(values) if values else None, 'max': max(values) if values else None,
                     'last': values[-1] if values else None})
    return rows


def summarize_targets(archive: Path) -> dict:
    doc = _load_json(archive / 'meta' / 'targets.json') or {}
    by_job: dict[str, dict] = {}
    for a in doc.get('activeTargets', []):
        job = a.get('labels', {}).get('job', '?')
        d = by_job.setdefault(job, {'up': 0, 'down': 0, 'errors': []})
        if a.get('health') == 'up':
            d['up'] += 1
        else:
            d['down'] += 1
            if a.get('lastError') and len(d['errors']) < 5:
                d['errors'].append(str(a['lastError'])[:120])
    return by_job


def build_summary(archive: Path) -> dict:
    manifest = _load_json(archive / 'manifest.json') or {}
    index = _load_json(archive / 'series_index.json') or {}
    by_prefix: dict[str, dict] = {}
    for metric, info in index.items():
        prefix = metric.split('_')[0]
        d = by_prefix.setdefault(prefix, {'metrics': 0, 'series': 0, 'samples': 0})
        d['metrics'] += 1
        d['series'] += info.get('series', 0)
        d['samples'] += info.get('samples', 0)
    top = sorted(index.items(), key=lambda kv: kv[1].get('series', 0), reverse=True)[:15]
    summary = {
        'label': manifest.get('label'), 'window': manifest.get('window'), 'windows': manifest.get('windows', []),
        'totals': manifest.get('totals'), 'clock_offset_s': manifest.get('clock_offset_s'),
        'targets_by_job': summarize_targets(archive),
        'stages': summarize_stages(_load_json(archive / 'signals' / 'stages.json')),
        'signals': summarize_signals(archive),
        'runs': _load_json(archive / 'runs.json') or [],
        'series_by_prefix': dict(sorted(by_prefix.items())),
        'top_series_metrics': [{'metric': m, 'series': i.get('series'), 'samples': i.get('samples')} for m, i in top],
        'privacy_hits': sum(i.get('privacy_hits', 0) for i in index.values()),
    }
    return summary


def write_readme(archive: Path, summary: dict) -> None:
    w = summary.get('window') or {}
    lines = [f'# 관측기 실험 기록 · {summary.get("label")}', '',
             f'- 구간: {w.get("start")} ~ {w.get("end")} (UTC) · 보관 회차 {len(summary.get("windows", []))}',
             f'- 총계: {json.dumps(summary.get("totals"), ensure_ascii=False)}',
             f'- 관측기 시계 − 이 PC 시계: {summary.get("clock_offset_s")} 초',
             f'- 라벨 값 원문·경로 흔적 계열: {summary.get("privacy_hits")} (0 이어야 한다)',
             f'- 보관 실패 지표: {sum(len(w.get("errors", [])) for w in summary.get("windows", []))} (0 이어야 한다. 있으면 같은 구간을 --archive 로 다시)', '',
             '## 구간 신호등(호스트 전체) — 어디가 먼저 빨갰나', '',
             '| 구간 | 최악 | 처음 주의 | 처음 위험 | 마지막 | 표본 분포 |', '|---|---|---|---|---|---|']
    for r in summary.get('stages', []):
        lines.append(f'| {r["title"]} ({r["stage"]}) | {r["worst"]} | {r["first_warn"] or "-"} | {r["first_crit"] or "-"} '
                     f'| {r["last"] or "-"} | {json.dumps(r["points"], ensure_ascii=False)} |')
    crit = [s for s in summary.get('signals', []) if s.get('crit_points')]
    lines += ['', '## 위험에 닿은 신호', '']
    if crit:
        lines += ['| 신호 | 구간 | 처음 위험 | 위험 표본 | 최소 | 최대 | 마지막 |', '|---|---|---|---|---|---|---|']
        for s in sorted(crit, key=lambda s: s['first_crit'] or ''):
            lines.append(f'| {s["title"]} ({s["id"]}) | {s["stage"]} | {s["first_crit"]} | {s["crit_points"]} '
                         f'| {s["min"]} | {s["max"]} | {s["last"]} |')
    else:
        lines.append('없음(또는 신호 평가 결과 없음).')
    lines += ['', '## 수집 대상(보관 시점)', '']
    for job, d in summary.get('targets_by_job', {}).items():
        lines.append(f'- {job}: up {d["up"]} · down {d["down"]}' + (f' · 오류 예: {d["errors"][0]}' if d['errors'] else ''))
    runs = summary.get('runs', [])
    lines += ['', '## 발생기 실행 구간(oht_sim_running)', '']
    lines += [f'- {r["host"]}: {r["start"]} ~ {r["end"]} ({r["seconds"]} s{" · 열림" if r.get("open") else ""})' for r in runs] or ['없음']
    lines += ['', '## 파일', '',
              '- `samples/<지표>.jsonl.gz`: 한 줄 = 계열 하나 `{"metric","labels","t":[epoch 초],"v":[값]}`. 보간 없는 원시 표본.',
              '- `signals/<id>.json`: OPS-806 신호 값·상태(0 정상 1 주의 2 위험) 15초 간격. `scopes.all` 과 호스트별.',
              '- `signals/stages.json`: 구간 신호등(-1 미배치). `signals/definitions.json`: 임계값·설명.',
              '- `meta/`: targets(수집 대상·마지막 오류) · metadata(지표 설명) · tsdb(계열 수 상위) · config · Grafana annotations.',
              '- `logs/`: 관측 컨테이너 로그. `runs.json`: 발생기 실행 구간. `series_index.json`: 지표별 계열·표본 수.', '',
              '## 읽는 법', '', '```python',
              'import gzip, json, pandas as pd',
              'rows = []',
              'for line in gzip.open("samples/oht_queue_lag.jsonl.gz", "rt", encoding="utf-8"):',
              '    s = json.loads(line)',
              '    for t, v in zip(s["t"], s["v"]):',
              '        rows.append({**s["labels"], "t": pd.to_datetime(t, unit="s", utc=True), "v": v})',
              'df = pd.DataFrame(rows)',
              '```', '',
              '또는 `python bench/obs/archive_experiment.py csv --archive <이 폴더> --metric oht_queue_lag` 로 긴 형식 CSV.', '',
              '`--follow` 로 만든 기록은 전송 지연분이 빠질 수 있다. 실험이 끝난 뒤 같은 구간을 one-shot 으로 한 번 더 보관하면 완전하다.']
    (archive / 'README.md').write_text('\n'.join(lines) + '\n', encoding='utf-8')


# ── 명령 ───────────────────────────────────────────────────────────────────────────────
def run_export(a: argparse.Namespace, log=print) -> int:
    conn = resolve_connection(a)
    if conn['password'] is None:
        log('ERROR: Prometheus password not found (use --prom-password-file or infra/observability/.env + secrets dir)')
        return 2
    prom = Prom(conn['prometheus'], conn['user'], conn['password'], timeout=a.timeout)
    status, _ = prom.ready()
    if status != 200:
        log(f'ERROR: {conn["prometheus"]}/-/ready → http {status} (계정 · 주소 · 바인드 IP 확인)')
        return 2
    now = time.time()
    try:
        offset = prom.server_time() - time.time()
    except PromError as e:
        log(f'ERROR: time() query failed: {e}')
        return 2
    if a.follow:
        start = parse_when(a.start, now) if a.start else now - parse_duration(a.last or '0s') if a.last else now
        end = now - a.lag
    else:
        end = parse_when(a.end, now) if a.end else now
        start = parse_when(a.start, now) if a.start else end - parse_duration(a.last or '1h')
    if end <= start and not a.follow:
        log(f'ERROR: empty window {iso(start)} .. {iso(end)}')
        return 2
    label = re.sub(r'[^A-Za-z0-9_.-]+', '-', a.label or 'obs').strip('-') or 'obs'
    archive = ensure_under_data(Path(a.archive)) if a.archive else ensure_under_data(Path(a.output_root) / f'{label}_{stamp(start)}')
    append = archive.exists() and (archive / 'manifest.json').is_file()
    archive.mkdir(parents=True, exist_ok=True)
    manifest = (_load_json(archive / 'manifest.json') if append else None) or {
        'tool': f'archive_experiment.py v{TOOL_VERSION}', 'label': label, 'created': iso(now), 'prometheus': conn['prometheus'],
        'grafana': conn['grafana'], 'prom_user': conn['user'], 'windows': [], 'notes': [], 'totals': {'series': 0, 'samples': 0}}
    manifest['clock_offset_s'] = round(offset, 3)
    if a.note:
        manifest['notes'].append({'at': iso(now), 'note': a.note})
    index = (_load_json(archive / 'series_index.json') if append else None) or {}
    sig = None if a.no_signals else load_signals()
    log(f'archive: {archive}\nprometheus: {conn["prometheus"]} (user {conn["user"]}) · clock offset {offset:+.3f}s'
        + (' · signals.py not found, skipping signals' if sig is None and not a.no_signals else ''))

    def one_window(s: float, e: float, is_last: bool) -> None:
        log(f'window {iso(s)} .. {iso(e)} ({round(e - s)} s)')
        idx, totals = export_samples(prom, archive, s, e, a.chunk, append=True, log=log)
        for m, info in idx.items():
            old = index.get(m)
            if old:
                old['series'] = max(old['series'], info['series'])     # 같은 계열이 회차마다 다시 쓰이므로 최대값
                old['samples'] += info['samples']
                old['label_keys'] = sorted(set(old['label_keys']) | set(info['label_keys']))
                old['privacy_hits'] = max(old.get('privacy_hits', 0), info['privacy_hits'])
            else:
                index[m] = info
        hosts = []
        try:
            hosts = [h for h in prom.label_values('host', s, e) if h]
        except PromError:
            pass
        sig_stats = None
        if sig is not None:
            sig_stats = export_signals(prom, sig, archive, s, e, a.step, hosts, append=True, log=log)
        meta = export_meta(prom, conn, archive, s, e, log=log)
        logs = export_container_logs(archive, a.obs_project, s, e, log=log) if not a.no_logs else {'skipped': '--no-logs'}
        running = _load_series(archive, 'oht_sim_running')
        (archive / 'runs.json').write_text(json.dumps(detect_runs(running), ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
        manifest['windows'].append({'start': iso(s), 'end': iso(e), 'exported_at': iso(time.time()), 'metrics': totals['metrics'],
                                    'series': totals['series'], 'samples': totals['samples'], 'empty_metrics': totals['empty_metrics'],
                                    'errors': totals['errors'], 'hosts': hosts, 'signals': sig_stats, 'meta': meta, 'logs': logs,
                                    'api_calls': prom.calls})
        failed_windows[0] += 1 if totals['errors'] else 0
        manifest['window'] = {'start': manifest['windows'][0]['start'], 'end': iso(e)}
        manifest['totals'] = {'metrics': len(index), 'series': sum(i['series'] for i in index.values()),
                              'samples': sum(i['samples'] for i in index.values()),
                              'privacy_hits': sum(i.get('privacy_hits', 0) for i in index.values())}
        manifest['args'] = {k: v for k, v in vars(a).items() if 'password' not in k and k not in ('cmd', 'func')}
        (archive / 'series_index.json').write_text(json.dumps(index, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
        (archive / 'manifest.json').write_text(json.dumps(manifest, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
        summary = build_summary(archive)
        (archive / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
        write_readme(archive, summary)
        log(f'  done: {manifest["totals"]} · api calls {prom.calls}'
            + (f' · 실패 지표 {len(totals["errors"])}개(manifest.windows[].errors)' if totals['errors'] else ''))

    failed_windows = [0]
    if not a.follow:
        one_window(start, end, True)
        return 1 if failed_windows[0] else 0
    log(f'follow: every {a.interval}s, lag {a.lag}s (Ctrl+C to stop)')
    cursor = start
    try:
        while True:
            e = time.time() - a.lag
            if e > cursor:
                one_window(cursor, e, False)
                cursor = e
            time.sleep(a.interval)
    except KeyboardInterrupt:
        e = time.time() - a.lag
        if e > cursor:
            one_window(cursor, e, True)
        log('follow stopped')
    return 1 if failed_windows[0] else 0


def _load_series(archive: Path, metric: str) -> list[dict]:
    path = archive / 'samples' / (safe_name(metric) + '.jsonl.gz')
    if not path.is_file():
        return []
    rows = []
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        for line in f:
            if line.strip():
                rows.append(json.loads(line))
    return merge_series([[{'metric': {**r['labels'], '__name__': r['metric']},
                           'values': [[t, v] for t, v in zip(r['t'], r['v'])]} for r in rows]])


def run_csv(a: argparse.Namespace, log=print) -> int:
    archive = Path(a.archive)
    series = _load_series(archive, a.metric)
    if not series:
        log(f'no samples for {a.metric} in {archive}')
        return 1
    keys = sorted({k for s in series for k in s['labels']})
    out = Path(a.out) if a.out else archive / 'csv' / (safe_name(a.metric) + '.csv')
    out.parent.mkdir(parents=True, exist_ok=True)
    n = 0
    with out.open('w', newline='', encoding='utf-8') as f:
        w = csv.writer(f)
        w.writerow(['time_utc', 'epoch_s', 'value', *keys])
        for s in series:
            for t, v in zip(s['t'], s['v']):
                w.writerow([iso(t), t, v, *[s['labels'].get(k, '') for k in keys]])
                n += 1
    log(f'{out} ({len(series)} series, {n} rows)')
    return 0


def run_summary(a: argparse.Namespace, log=print) -> int:
    archive = Path(a.archive)
    if not (archive / 'manifest.json').is_file():
        log(f'not an archive: {archive}')
        return 1
    summary = build_summary(archive)
    (archive / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
    write_readme(archive, summary)
    log(json.dumps({k: summary[k] for k in ('label', 'window', 'totals', 'stages')}, ensure_ascii=False, indent=1))
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest='cmd')
    ex = sub.add_parser('export', help='구간의 모든 표본 · 신호 · 메타 · 로그를 보관(기본)')
    ex.add_argument('--start', help='ISO 8601 UTC · now-30m · -30m')
    ex.add_argument('--end', help='기본 now')
    ex.add_argument('--last', help='--start 없이 끝에서 거슬러 가는 길이(예 2h). 기본 1h')
    ex.add_argument('--label', default='obs', help='폴더 이름 앞부분(실험 이름)')
    ex.add_argument('--note', help='manifest 에 남길 메모(장비 수 · 토폴로지 · 장애 주입 등)')
    ex.add_argument('--output-root', default=str(ROOT / 'data' / 'obs-archive'))
    ex.add_argument('--archive', help='기존 폴더에 덧붙인다(follow 재개 · 구간 추가)')
    ex.add_argument('--env-file', default=str(ROOT / 'infra' / 'observability' / '.env'))
    ex.add_argument('--prometheus', help='기본 .env 의 바인드 IP · 포트')
    ex.add_argument('--grafana')
    ex.add_argument('--prom-user')
    ex.add_argument('--prom-password-file')
    ex.add_argument('--prom-password', help='가능하면 파일을 쓴다(명령 이력에 남지 않게)')
    ex.add_argument('--step', type=float, default=DEFAULT_STEP, help='신호 평가 간격(초)')
    ex.add_argument('--chunk', type=float, default=RAW_CHUNK_S, help='원시 표본 질의 한 번의 구간(초)')
    ex.add_argument('--timeout', type=float, default=120)
    ex.add_argument('--obs-project', default='oht-obs', help='컨테이너 로그를 가져올 compose project')
    ex.add_argument('--no-signals', action='store_true')
    ex.add_argument('--no-logs', action='store_true')
    ex.add_argument('--follow', action='store_true', help='실험 중 주기적으로 덧붙인다')
    ex.add_argument('--interval', type=float, default=300)
    ex.add_argument('--lag', type=float, default=60, help='follow 에서 지금보다 이만큼 전까지만(전송 지연 여유)')
    ex.set_defaults(func=run_export)
    c = sub.add_parser('csv', help='보관된 지표 하나를 긴 형식 CSV 로')
    c.add_argument('--archive', required=True)
    c.add_argument('--metric', required=True)
    c.add_argument('--out')
    c.set_defaults(func=run_csv)
    s = sub.add_parser('summary', help='summary.json · README.md 다시 만들기')
    s.add_argument('--archive', required=True)
    s.set_defaults(func=run_summary)
    return p


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv or argv[0] not in ('export', 'csv', 'summary', '-h', '--help'):
        argv.insert(0, 'export')
    a = build_parser().parse_args(argv)
    return a.func(a)


if __name__ == '__main__':
    sys.exit(main())
