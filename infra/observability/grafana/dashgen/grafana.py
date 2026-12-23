"""OPS-806 · Grafana Classic 대시보드 JSON 조각(표준 라이브러리만). 패널 모양 규칙을 한 곳에 둔다.

- datasource uid 는 OPS-811 provisioning 의 oht-prometheus 고정.
- 상태(0/1/2)는 value mapping 으로 글자 + 색. 배경색은 신호등에만 쓰고 나머지 수치는 중립색 → 임계 넘을 때만 노랑/빨강.
- 현재 상태 패널은 instant 쿼리만 쓴다(옛 값이 남지 않게). 추세 그래프는 $__rate_interval 을 쓴다.
"""
from __future__ import annotations

DS = {'type': 'prometheus', 'uid': 'oht-prometheus'}
GREEN, YELLOW, RED, GRAY, TEXT = 'green', 'yellow', 'red', '#6e7079', 'text'

STATE_MAPPINGS = [{
    'type': 'value',
    'options': {
        '0': {'text': '정상', 'color': GREEN, 'index': 0},
        '1': {'text': '주의', 'color': YELLOW, 'index': 1},
        '2': {'text': '위험', 'color': RED, 'index': 2},
        '-1': {'text': '미배치', 'color': GRAY, 'index': 3},
    },
}]


def steps(warn=None, crit=None, direction='up', base=TEXT):
    """임계값 단계. direction=down 이면 낮을수록 나쁨(빨강이 맨 아래)."""
    if direction == 'up':
        out = [{'color': base, 'value': None}]
        if warn is not None:
            out.append({'color': YELLOW, 'value': warn})
        if crit is not None:
            out.append({'color': RED, 'value': crit})
        return {'mode': 'absolute', 'steps': out}
    out = [{'color': RED if crit is not None else (YELLOW if warn is not None else base), 'value': None}]
    if crit is not None and warn is not None:
        out.append({'color': YELLOW, 'value': crit})
        out.append({'color': base, 'value': warn})
    elif crit is not None:
        out.append({'color': base, 'value': crit})
    elif warn is not None:
        out.append({'color': base, 'value': warn})
    return {'mode': 'absolute', 'steps': out}


def target(expr, legend='', ref='A', instant=False, fmt='time_series'):
    t = {'refId': ref, 'datasource': DS, 'expr': expr, 'legendFormat': legend or '__auto', 'format': fmt}
    if instant:
        t.update({'instant': True, 'range': False})
    else:
        t.update({'instant': False, 'range': True})
    return t


def _refs(n):
    letters = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ'
    return [letters[i] if i < 26 else letters[i // 26 - 1] + letters[i % 26] for i in range(n)]


def stat(title, desc, exprs, unit='none', warn=None, crit=None, direction='up', mappings=None, color_mode='value',
         no_value='미배치', decimals=None, links=None, text_mode='auto', base=TEXT, legends=None, name_inside=None):
    """name_inside: 좁은 칸에서 제목이 아이콘에 밀려 잘리므로(화면 확인) 이름을 칸 안 값 위에 쓴다. 값이 하나인 칸은 기본 켬."""
    exprs = exprs if isinstance(exprs, list) else [exprs]
    if name_inside is None:
        name_inside = len(exprs) == 1 and text_mode == 'auto'
    if name_inside:
        legends, text_mode, shown_title = [title], 'value_and_name', ''
    else:
        legends, shown_title = legends or [''] * len(exprs), title
    p = {
        'type': 'stat', 'title': shown_title, 'description': f'**{title}** — {desc}' if name_inside else desc, 'datasource': DS,
        'targets': [target(e, legends[i], r, instant=True) for i, (e, r) in enumerate(zip(exprs, _refs(len(exprs))))],
        'fieldConfig': {'defaults': {'unit': unit, 'noValue': no_value, 'color': {'mode': 'thresholds'},
                                     'thresholds': steps(warn, crit, direction, base), 'mappings': mappings or []},
                        'overrides': []},
        'options': {'reduceOptions': {'calcs': ['lastNotNull'], 'fields': '', 'values': False},
                    'colorMode': color_mode, 'graphMode': 'none', 'textMode': text_mode, 'justifyMode': 'center',
                    'orientation': 'auto', 'wideLayout': True, 'showPercentChange': False},
    }
    if decimals is not None:
        p['fieldConfig']['defaults']['decimals'] = decimals
    if links:
        p['links'] = links
    return p


def state_tile(title, desc, expr, link=None):
    """구간 신호등: 0/1/2 → 정상/주의/위험(배경색). 대상이 없으면 미배치(회색 글자)."""
    p = stat(title, desc, expr, mappings=STATE_MAPPINGS, color_mode='background', no_value='미배치', base=GRAY,
             links=[link] if link else None, name_inside=True)
    p['fieldConfig']['defaults']['thresholds'] = {'mode': 'absolute', 'steps': [
        {'color': GRAY, 'value': None}, {'color': GREEN, 'value': 0}, {'color': YELLOW, 'value': 1}, {'color': RED, 'value': 2}]}
    return p


def timeseries(title, desc, series, unit='none', warn=None, crit=None, direction='up', stack=False, min_zero=True,
               legend_calcs=('lastNotNull', 'max'), decimals=None, fill=10):
    """series: [(expr, legend)]. 임계값이 있으면 점선 + 옅은 영역으로 그린다."""
    custom = {'drawStyle': 'line', 'lineWidth': 1, 'fillOpacity': fill, 'showPoints': 'never', 'spanNulls': False,
              'gradientMode': 'none', 'axisSoftMin': 0 if min_zero else None,
              'stacking': {'mode': 'normal' if stack else 'none', 'group': 'A'},
              'thresholdsStyle': {'mode': 'line+area' if (warn is not None or crit is not None) else 'off'}}
    custom = {k: v for k, v in custom.items() if v is not None}
    p = {
        'type': 'timeseries', 'title': title, 'description': desc, 'datasource': DS,
        'targets': [target(e, l, r) for (e, l), r in zip(series, _refs(len(series)))],
        'fieldConfig': {'defaults': {'unit': unit, 'custom': custom, 'color': {'mode': 'palette-classic'},
                                     'thresholds': steps(warn, crit, direction, 'transparent'), 'noValue': '데이터 없음'},
                        'overrides': []},
        'options': {'legend': {'displayMode': 'table', 'placement': 'bottom', 'showLegend': True, 'calcs': list(legend_calcs)},
                    'tooltip': {'mode': 'multi', 'sort': 'desc'}},
    }
    if decimals is not None:
        p['fieldConfig']['defaults']['decimals'] = decimals
    return p


def bargauge(title, desc, series, unit='percent', warn=70, crit=90, max_value=100):
    """포화 상위: 0~100% 가로 막대. 모든 막대가 같은 방향(클수록 나쁨)."""
    return {
        'type': 'bargauge', 'title': title, 'description': desc, 'datasource': DS,
        'targets': [target(e, l, r, instant=True) for (e, l), r in zip(series, _refs(len(series)))],
        'fieldConfig': {'defaults': {'unit': unit, 'min': 0, 'max': max_value, 'noValue': '미배치',
                                     'color': {'mode': 'thresholds'}, 'thresholds': steps(warn, crit, 'up', GREEN)},
                        'overrides': []},
        'options': {'displayMode': 'basic', 'orientation': 'horizontal', 'showUnfilled': True, 'valueMode': 'color',
                    'namePlacement': 'left', 'sizing': 'auto', 'minVizHeight': 14, 'maxVizHeight': 24,
                    'reduceOptions': {'calcs': ['lastNotNull'], 'fields': '', 'values': False}},
    }


def table(title, desc, exprs, renames=None, state_col=None, sort_col=None, sort_desc=True, units=None, legends=None,
          hide=('Time',), filter_not_null=None):
    """instant 표. 여러 쿼리를 라벨로 합친다(merge). state_col 은 0/1/2 를 글자 + 배경색으로."""
    exprs = exprs if isinstance(exprs, list) else [exprs]
    legends = legends or [''] * len(exprs)
    transforms = [{'id': 'merge', 'options': {}}]
    rename = dict(renames or {})
    transforms.append({'id': 'organize', 'options': {'excludeByName': {h: True for h in hide}, 'renameByName': rename,
                                                      'indexByName': {}}})
    if filter_not_null:
        transforms.append({'id': 'filterByValue', 'options': {
            'type': 'exclude', 'match': 'any',
            'filters': [{'fieldName': filter_not_null, 'config': {'id': 'isNull', 'options': {}}}]}})
    if sort_col:
        transforms.append({'id': 'sortBy', 'options': {'sort': [{'field': sort_col, 'desc': sort_desc}]}})
    overrides = []
    if state_col:
        overrides.append({'matcher': {'id': 'byName', 'options': state_col}, 'properties': [
            {'id': 'mappings', 'value': STATE_MAPPINGS},
            {'id': 'custom.cellOptions', 'value': {'type': 'color-background', 'mode': 'basic'}},
            {'id': 'thresholds', 'value': {'mode': 'absolute', 'steps': [
                {'color': GREEN, 'value': None}, {'color': YELLOW, 'value': 1}, {'color': RED, 'value': 2}]}},
            {'id': 'custom.width', 'value': 70}]})
    for col, unit in (units or {}).items():
        overrides.append({'matcher': {'id': 'byName', 'options': col}, 'properties': [{'id': 'unit', 'value': unit}]})
    return {
        'type': 'table', 'title': title, 'description': desc, 'datasource': DS,
        'targets': [target(e, legends[i], r, instant=True, fmt='table') for i, (e, r) in enumerate(zip(exprs, _refs(len(exprs))))],
        'transformations': transforms,
        'fieldConfig': {'defaults': {'noValue': '없음', 'custom': {'align': 'auto', 'cellOptions': {'type': 'auto'}},
                                     'thresholds': steps(None, None)}, 'overrides': overrides},
        'options': {'showHeader': True, 'cellHeight': 'sm', 'footer': {'show': False, 'reducer': ['sum'], 'fields': ''}},
    }


def text(title, md):
    return {'type': 'text', 'title': title, 'options': {'mode': 'markdown', 'content': md,
                                                         'code': {'language': 'plaintext', 'showLineNumbers': False}}}


def row(title, collapsed=False):
    return {'type': 'row', 'title': title, 'collapsed': collapsed, 'panels': []}


def link_to(uid, title):
    return {'title': title, 'url': f'/d/{uid}?${{__url_time_range}}&${{host:queryparam}}', 'targetBlank': False}


class Layout:
    """24칸 격자에 위→아래로 채운다. put(panel, w, h) 는 줄이 넘치면 다음 줄로."""

    def __init__(self):
        self.panels, self.x, self.y, self.row_h, self.next_id = [], 0, 0, 0, 1

    def put(self, panel, w, h):
        if self.x + w > 24:
            self.newline()
        panel = dict(panel)
        panel['id'] = self.next_id
        self.next_id += 1
        panel['gridPos'] = {'x': self.x, 'y': self.y, 'w': w, 'h': h}
        self.panels.append(panel)
        self.x += w
        self.row_h = max(self.row_h, h)
        return panel

    def newline(self):
        if self.x:
            self.y += self.row_h
        self.x, self.row_h = 0, 0

    def section(self, title, collapsed=False):
        self.newline()
        self.put(row(title, collapsed), 24, 1)
        self.newline()


def host_var():
    return {'name': 'host', 'label': '노트북(host)', 'type': 'query', 'datasource': DS,
            'query': {'query': 'label_values(up, host)', 'refId': 'host'}, 'definition': 'label_values(up, host)',
            'refresh': 2, 'includeAll': True, 'multi': True, 'allValue': '.*', 'sort': 1,
            'current': {'selected': True, 'text': ['All'], 'value': ['$__all']}, 'options': [], 'hide': 0}


def query_var(name, label, query):
    return {'name': name, 'label': label, 'type': 'query', 'datasource': DS, 'query': {'query': query, 'refId': name},
            'definition': query, 'refresh': 2, 'includeAll': True, 'multi': True, 'allValue': '.*', 'sort': 1,
            'current': {'selected': True, 'text': ['All'], 'value': ['$__all']}, 'options': [], 'hide': 0}


def run_annotation():
    return {'name': '시험 실행 시작·종료', 'datasource': DS, 'enable': True, 'iconColor': 'blue', 'hide': False,
            'expr': 'changes(max(oht_sim_running{host=~"$host"})[1m:15s]) > 0', 'step': '30s',
            'titleFormat': '시험 실행 상태 변화', 'textFormat': '발생기 실행 상태가 바뀌었다(oht_sim_running).'}


def dashboard(uid, title, description, layout, variables=None, tags=(), links=None, annotations=True):
    ann = [{'builtIn': 1, 'datasource': {'type': 'grafana', 'uid': '-- Grafana --'}, 'enable': True, 'hide': True,
            'iconColor': 'rgba(0, 211, 255, 1)', 'name': 'Annotations & Alerts', 'type': 'dashboard'}]
    if annotations:
        ann.append(run_annotation())
    return {
        'uid': uid, 'title': title, 'description': description, 'tags': ['ops-806', *tags], 'editable': False,
        'schemaVersion': 39, 'version': 1, 'refresh': '15s', 'time': {'from': 'now-30m', 'to': 'now'},
        'timepicker': {'refresh_intervals': ['15s', '30s', '1m', '5m']}, 'timezone': 'browser',
        'graphTooltip': 1, 'fiscalYearStartMonth': 0, 'liveNow': False, 'weekStart': '',
        'templating': {'list': variables or [host_var()]}, 'annotations': {'list': ann},
        'links': links or [], 'panels': layout.panels,
    }
